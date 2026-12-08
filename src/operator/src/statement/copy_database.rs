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

use std::str::FromStr;
use std::sync::Arc;

use client::{Output, OutputData, OutputMeta};
use common_catalog::format_full_table_name;
use common_datasource::file_format::Format;
use common_datasource::lister::{Lister, Source};
use common_datasource::object_store::{
    LocalFileAccess, RemoteStorageAccess, build_backend, build_backend_for_write,
};
use common_telemetry::{debug, error, info, tracing};
use futures::future::try_join_all;
use object_store::Entry;
use regex::Regex;
use session::context::QueryContextRef;
use snafu::ResultExt;
use table::TableRef;
use table::requests::{CopyDatabaseRequest, CopyDirection, CopyTableRequest};
use tokio::sync::Semaphore;

use crate::error;
use crate::statement::StatementExecutor;
use crate::statement::database_copy::{
    database_import_source, parse_parallelism_from_option_map, prepare_database_export_files,
    validate_database_directory, validate_database_export_layout,
};

pub(crate) const COPY_DATABASE_TIME_START_KEY: &str = "start_time";
pub(crate) const COPY_DATABASE_TIME_END_KEY: &str = "end_time";
pub(crate) const CONTINUE_ON_ERROR_KEY: &str = "continue_on_error";

impl StatementExecutor {
    #[tracing::instrument(skip_all)]
    pub(crate) async fn copy_database_to(
        &self,
        req: CopyDatabaseRequest,
        ctx: QueryContextRef,
    ) -> error::Result<Output> {
        let tables = self
            .capture_database_export_tables(&req, None, &ctx)
            .await?;
        self.copy_database_to_tables(req, tables, ctx).await
    }

    /// Exports the captured tables without enumerating the database again.
    pub async fn copy_database_to_tables(
        &self,
        req: CopyDatabaseRequest,
        tables: Vec<TableRef>,
        ctx: QueryContextRef,
    ) -> error::Result<Output> {
        validate_database_export_layout(&req.with)?;
        validate_database_directory(&req.location)?;
        let parallelism = parse_parallelism_from_option_map(&req.with);
        info!(
            "Copy database {}.{} to dir: {}, time: {:?}, parallelism: {}",
            req.catalog_name, req.schema_name, req.location, req.time_range, parallelism
        );
        let num_tables = tables.len();

        let suffix = Format::try_from(&req.with)
            .context(error::ParseFileFormatSnafu)?
            .suffix();

        let outputs = prepare_database_export_files(
            &req.location,
            tables.iter().map(|table| table.table_info().name.clone()),
            suffix,
            false,
        )?;
        build_backend_for_write(
            &req.location,
            &req.connection,
            &self.local_file_access,
            &self.remote_storage_access,
        )
        .await
        .context(error::BuildBackendSnafu)?;

        let mut tasks = Vec::with_capacity(num_tables);
        let semaphore = Arc::new(Semaphore::new(parallelism));

        for (i, (table, output)) in tables.into_iter().zip(outputs).enumerate() {
            let table_name = table.table_info().name.clone();
            let semaphore_moved = semaphore.clone();
            let table_file = output.location;
            let table_no = i + 1;
            let moved_ctx = ctx.clone();
            let full_table_name =
                format_full_table_name(&req.catalog_name, &req.schema_name, &table_name);
            let copy_table_req = CopyTableRequest {
                catalog_name: req.catalog_name.clone(),
                schema_name: req.schema_name.clone(),
                table_name,
                location: table_file.clone(),
                with: req.with.clone(),
                connection: req.connection.clone(),
                pattern: None,
                direction: CopyDirection::Export,
                timestamp_range: req.time_range,
                limit: None,
            };

            tasks.push(async move {
                let _permit = semaphore_moved.acquire().await.unwrap();
                info!(
                    "Copy table({}/{}): {} to {}",
                    table_no, num_tables, full_table_name, table_file
                );
                self.copy_captured_table_to(table, copy_table_req, moved_ctx)
                    .await
            });
        }

        let results = try_join_all(tasks).await?;
        let exported_rows = results.into_iter().sum();
        Ok(Output::new_with_affected_rows(exported_rows))
    }

    /// Imports data to database from a given location and returns total rows imported.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn copy_database_from(
        &self,
        req: CopyDatabaseRequest,
        ctx: QueryContextRef,
    ) -> error::Result<Output> {
        let requests = self.prepare_database_import(&req).await?;
        self.copy_database_from_requests(req, requests, ctx).await
    }

    /// Lists and resolves all destination tables before importing any rows.
    pub async fn prepare_database_import(
        &self,
        req: &CopyDatabaseRequest,
    ) -> error::Result<Vec<CopyTableRequest>> {
        if let Some(layout) = req.with.get("metric_data_layout") {
            return error::InvalidCopyParameterSnafu {
                key: "metric_data_layout",
                value: layout,
            }
            .fail();
        }
        validate_database_directory(&req.location)?;

        let suffix = Format::try_from(&req.with)
            .context(error::ParseFileFormatSnafu)?
            .suffix();

        let entries = list_files_to_copy(
            req,
            suffix,
            &self.local_file_access,
            &self.remote_storage_access,
        )
        .await?;

        let continue_on_error = req
            .with
            .get(CONTINUE_ON_ERROR_KEY)
            .and_then(|v| bool::from_str(v).ok())
            .unwrap_or(false);

        let mut requests = Vec::with_capacity(entries.len());

        for e in entries {
            let (table_name, location) = match database_import_source(&req.location, e.path()) {
                Ok(source) => source,
                Err(err) => {
                    if continue_on_error {
                        error!(err; "Failed to import table from file: {:?}", e);
                        continue;
                    } else {
                        return Err(err);
                    }
                }
            };

            requests.push(CopyTableRequest {
                catalog_name: req.catalog_name.clone(),
                schema_name: req.schema_name.clone(),
                table_name,
                location,
                with: req.with.clone(),
                connection: req.connection.clone(),
                pattern: None,
                direction: CopyDirection::Import,
                timestamp_range: None,
                limit: None,
            });
        }
        Ok(requests)
    }

    /// Imports the prepared file requests without listing the source again.
    pub async fn copy_database_from_requests(
        &self,
        req: CopyDatabaseRequest,
        requests: Vec<CopyTableRequest>,
        ctx: QueryContextRef,
    ) -> error::Result<Output> {
        let parallelism = parse_parallelism_from_option_map(&req.with);
        info!(
            "Copy database {}.{} from dir: {}, time: {:?}, parallelism: {}",
            req.catalog_name, req.schema_name, req.location, req.time_range, parallelism
        );
        let continue_on_error = req
            .with
            .get(CONTINUE_ON_ERROR_KEY)
            .and_then(|v| bool::from_str(v).ok())
            .unwrap_or(false);
        let mut tasks = Vec::with_capacity(requests.len());
        let semaphore = Arc::new(Semaphore::new(parallelism));
        for req in requests {
            let moved_ctx = ctx.clone();
            let moved_table_name = req.table_name.clone();
            let moved_semaphore = semaphore.clone();
            tasks.push(async move {
                let _permit = moved_semaphore.acquire().await.unwrap();
                debug!("Copy table, arg: {:?}", req);
                match self.copy_table_from(req, moved_ctx).await {
                    Ok(o) => {
                        let (rows, cost) = o.extract_rows_and_cost();
                        Ok((rows, cost))
                    }
                    Err(err) => {
                        if continue_on_error {
                            error!(err; "Failed to import file to table: {}", moved_table_name);
                            Ok((0, 0))
                        } else {
                            Err(err)
                        }
                    }
                }
            });
        }

        let results = try_join_all(tasks).await?;
        let (rows_inserted, insert_cost) = results
            .into_iter()
            .fold((0, 0), |(acc_rows, acc_cost), (rows, cost)| {
                (acc_rows + rows, acc_cost + cost)
            });

        Ok(Output::new(
            OutputData::AffectedRows(rows_inserted),
            OutputMeta::new_with_cost(insert_cost),
        ))
    }
}

/// Lists all files with expected suffix that can be imported to database.
async fn list_files_to_copy(
    req: &CopyDatabaseRequest,
    suffix: &str,
    local_file_access: &LocalFileAccess,
    remote_storage_access: &RemoteStorageAccess,
) -> error::Result<Vec<Entry>> {
    let object_store = build_backend(
        &req.location,
        &req.connection,
        local_file_access,
        remote_storage_access,
    )
    .await
    .context(error::BuildBackendSnafu)?;

    let pattern =
        Regex::new(&format!("{}$", regex::escape(suffix))).context(error::BuildRegexSnafu)?;
    let lister = Lister::new(object_store, Source::Dir, "/".to_string(), Some(pattern));
    let entries = lister.list().await.context(error::ListObjectsSnafu)?;
    Ok(entries
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .collect())
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use common_datasource::object_store::{LocalFileAccess, RemoteStorageAccess};
    use object_store::ObjectStore;
    use object_store::services::Fs;
    use object_store::util::normalize_dir;
    #[cfg(not(windows))]
    use path_slash::PathExt;
    use table::requests::CopyDatabaseRequest;

    use crate::statement::copy_database::list_files_to_copy;
    use crate::statement::database_copy::database_import_source;

    #[tokio::test]
    async fn test_list_files_and_parse_table_name() {
        let dir = common_test_util::temp_dir::create_temp_dir("test_list_files_to_copy");
        let store_dir = normalize_dir(dir.path().to_str().unwrap());
        let builder = Fs::default().root(&store_dir);
        let object_store = ObjectStore::new(builder).unwrap();
        object_store.write("a.parquet", "").await.unwrap();
        object_store.write("b.parquet", "").await.unwrap();
        object_store.write("c.csv", "").await.unwrap();
        object_store.write("d", "").await.unwrap();
        object_store.write("e.f.parquet", "").await.unwrap();

        #[cfg(not(windows))]
        let location = normalize_dir(&dir.path().to_slash().unwrap());
        #[cfg(windows)]
        let location = format!("{}\\", dir.path().display());
        let request = CopyDatabaseRequest {
            catalog_name: "catalog_0".to_string(),
            schema_name: "schema_0".to_string(),
            location,
            with: [("FORMAT".to_string(), "parquet".to_string())]
                .into_iter()
                .collect(),
            connection: Default::default(),
            time_range: None,
        };
        let local_file_access = LocalFileAccess::sandboxed(dir.path()).unwrap();
        let listed = list_files_to_copy(
            &request,
            ".parquet",
            &local_file_access,
            &RemoteStorageAccess::unrestricted(),
        )
        .await
        .unwrap()
        .into_iter()
        .map(|e| {
            database_import_source(&request.location, e.path())
                .unwrap()
                .0
        })
        .collect::<HashSet<_>>();

        assert_eq!(
            ["a".to_string(), "b".to_string(), "e.f".to_string()]
                .into_iter()
                .collect::<HashSet<_>>(),
            listed
        );
    }

    #[tokio::test]
    async fn test_list_files_to_copy_ignores_non_matching_suffix_and_non_files() {
        let dir = common_test_util::temp_dir::create_temp_dir("test_list_files_to_copy_filter");
        for file in [
            "cpu.parquet",
            "e.f.parquet",
            "cpu.parquet.bak",
            "other_parquet",
            "upper.PARQUET",
            "metrics.csv",
            "metrics.csv.tmp",
            "other_csv",
        ] {
            std::fs::write(dir.path().join(file), "").unwrap();
        }
        for (subdir, nested) in [
            ("old_parquet", "inside.parquet"),
            ("sub.parquet", "nested.parquet"),
        ] {
            let nested_dir = dir.path().join(subdir);
            std::fs::create_dir(&nested_dir).unwrap();
            std::fs::write(nested_dir.join(nested), "").unwrap();
        }
        #[cfg(unix)]
        std::os::unix::fs::symlink("cpu.parquet", dir.path().join("link.parquet")).unwrap();

        #[cfg(not(windows))]
        let native_location = normalize_dir(&dir.path().to_slash().unwrap());
        #[cfg(windows)]
        let native_location = format!("{}\\", dir.path().display());
        let file_url = url::Url::from_directory_path(dir.path())
            .unwrap()
            .to_string();
        let local_file_access = LocalFileAccess::sandboxed(dir.path()).unwrap();

        for location in [native_location, file_url] {
            let parquet_req = CopyDatabaseRequest {
                catalog_name: "catalog_0".to_string(),
                schema_name: "schema_0".to_string(),
                location: location.clone(),
                with: [("FORMAT".to_string(), "parquet".to_string())]
                    .into_iter()
                    .collect(),
                connection: Default::default(),
                time_range: None,
            };
            let entries = list_files_to_copy(
                &parquet_req,
                ".parquet",
                &local_file_access,
                &RemoteStorageAccess::unrestricted(),
            )
            .await
            .unwrap();
            let mut paths = entries
                .iter()
                .map(|e| e.path().to_string())
                .collect::<Vec<_>>();
            paths.sort();
            assert_eq!(paths, vec!["cpu.parquet", "e.f.parquet"]);
            assert!(entries.iter().all(|e| e.metadata().is_file()));
            let tables = entries
                .iter()
                .map(|e| {
                    database_import_source(&parquet_req.location, e.path())
                        .unwrap()
                        .0
                })
                .collect::<HashSet<_>>();
            assert_eq!(
                tables,
                ["cpu".to_string(), "e.f".to_string()]
                    .into_iter()
                    .collect::<HashSet<_>>()
            );

            let csv_req = CopyDatabaseRequest {
                with: [("FORMAT".to_string(), "csv".to_string())]
                    .into_iter()
                    .collect(),
                ..parquet_req
            };
            let csv_entries = list_files_to_copy(
                &csv_req,
                ".csv",
                &local_file_access,
                &RemoteStorageAccess::unrestricted(),
            )
            .await
            .unwrap();
            let csv_paths = csv_entries
                .iter()
                .map(|e| e.path().to_string())
                .collect::<Vec<_>>();
            assert_eq!(csv_paths, vec!["metrics.csv"]);
            assert!(csv_entries.iter().all(|e| e.metadata().is_file()));
        }
    }

    #[tokio::test]
    async fn test_list_files_to_copy_s3_filters_directories_and_non_matching_keys() {
        use std::collections::HashMap;

        use axum::Router;
        use axum::http::{Method, Uri};
        use axum::response::IntoResponse;

        let app = Router::new().fallback(move |method: Method, uri: Uri| async move {
            assert_eq!(method, Method::GET);
            let query =
                axum::extract::Query::<HashMap<String, String>>::try_from_uri(&uri).unwrap();
            assert_eq!(query.get("prefix").unwrap(), "backup/schema/");
            assert_eq!(query.get("list-type").unwrap(), "2");
            "<ListBucketResult><IsTruncated>false</IsTruncated>\
             <Contents><Key>backup/schema/cpu.parquet</Key><LastModified>2026-09-01T00:00:00Z</LastModified><Size>0</Size></Contents>\
             <Contents><Key>backup/schema/a%23b.parquet</Key><LastModified>2026-09-01T00:00:00Z</LastModified><Size>0</Size></Contents>\
             <Contents><Key>backup/schema/cpu.parquet.bak</Key><LastModified>2026-09-01T00:00:00Z</LastModified><Size>0</Size></Contents>\
             <Contents><Key>backup/schema/other_parquet</Key><LastModified>2026-09-01T00:00:00Z</LastModified><Size>0</Size></Contents>\
             <Contents><Key>backup/schema/sub.parquet/</Key><LastModified>2026-09-01T00:00:00Z</LastModified><Size>0</Size></Contents>\
             <CommonPrefixes><Prefix>backup/schema/old_parquet/</Prefix></CommonPrefixes>\
             <CommonPrefixes><Prefix>backup/schema/dir.parquet/</Prefix></CommonPrefixes>\
             </ListBucketResult>"
                .into_response()
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let connection = HashMap::from([
            ("endpoint".into(), endpoint),
            ("region".into(), "us-east-1".into()),
            ("access_key_id".into(), "test".into()),
            ("secret_access_key".into(), "test".into()),
            ("disable_ec2_metadata".into(), "true".into()),
        ]);
        let request = CopyDatabaseRequest {
            catalog_name: "catalog_0".to_string(),
            schema_name: "schema_0".to_string(),
            location: "s3://bucket/backup/schema/".to_string(),
            with: [("FORMAT".to_string(), "parquet".to_string())]
                .into_iter()
                .collect(),
            connection,
            time_range: None,
        };

        let entries = list_files_to_copy(
            &request,
            ".parquet",
            &LocalFileAccess::Disabled,
            &RemoteStorageAccess::unrestricted(),
        )
        .await
        .unwrap();
        server.abort();

        let mut paths = entries
            .iter()
            .map(|e| e.path().to_string())
            .collect::<Vec<_>>();
        paths.sort();
        assert_eq!(paths, vec!["a%23b.parquet", "cpu.parquet"]);
        assert!(entries.iter().all(|e| e.metadata().is_file()));
        let tables = entries
            .iter()
            .map(|e| {
                database_import_source(&request.location, e.path())
                    .unwrap()
                    .0
            })
            .collect::<HashSet<_>>();
        assert_eq!(
            tables,
            ["a#b".to_string(), "cpu".to_string()]
                .into_iter()
                .collect::<HashSet<_>>()
        );
    }
}
