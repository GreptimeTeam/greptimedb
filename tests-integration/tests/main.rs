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

#![recursion_limit = "256"]

mod admin_function_event;
mod alter_table;
mod build_series_index;
mod copy_database_schema_evolution;
mod database_ddl_event;
mod dict_groupby_sst;
mod drain_datanode;
mod drop_table_region_move;
mod event_recorder_test_util;
#[macro_use]
mod grpc;
#[macro_use]
mod http;
mod flow_ddl_event;
mod gc_event;
mod join_selection;
mod json2;
mod jsonbench;
mod metadata_aggr;
mod metric_column_ids;
#[macro_use]
mod sql;
#[macro_use]
mod region_migration;
mod table_ddl_event;
mod truncate;
#[macro_use]
mod repartition;
mod repartition_event;
#[macro_use]
mod repartition_expr_version;
mod export_logical_tables;
mod mysql;
#[path = "../src/tests/native_histogram_export_ddl.rs"]
mod native_histogram_export_ddl;
mod native_prefix;
mod object_store_authority;
mod object_store_wal;
mod postgres_external_table;
mod reconciliation_event;
mod relational_external_table;
mod ssts_manifest;
mod view_ddl_event;
mod wal_prune_event;

#[rstest_reuse::template]
#[rstest::rstest]
#[case::standalone(false)]
#[case::distributed(true)]
#[tokio::test(flavor = "multi_thread")]
fn both_deployment_cases(#[case] distributed: bool) {}

grpc_tests!(File, S3, S3WithCache, Oss, Azblob, Gcs);

http_tests!(File, S3, S3WithCache, Oss, Azblob, Gcs);

http_local_tests!(
    test_health_api,
    test_status_api,
    test_metrics_api,
    test_splunk_health,
    test_splunk_health_is_public,
    test_dynamic_tracer_toggle,
    test_dashboard_path,
    test_test_pipeline_api,
);

#[tokio::test(flavor = "multi_thread")]
async fn test_http_auth_from_standalone_user_provider_config() {
    http::test_http_auth_from_standalone_user_provider_config().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metasrv_admin_http_auth_from_config() {
    http::test_metasrv_admin_http_auth_from_config().await;
}

sql_tests!(File);

region_migration_tests!(File);

repartition_tests!(File);

repartition_tests!(S3, S3WithCache, Oss, Azblob, Gcs);

repartition_expr_version_tests!(File);

repartition_expr_version_tests!(S3, S3WithCache, Oss, Azblob, Gcs);
// TODO(niebayes): add integration tests for remote wal.
