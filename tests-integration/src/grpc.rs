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

mod flight;
mod network;

use api::v1::QueryRequest;
use api::v1::greptime_request::Request;
use api::v1::query_request::Query;
use common_query::OutputData;
use common_recordbatch::RecordBatches;
use frontend::instance::Instance;
use servers::query_handler::grpc::GrpcQueryHandler;
use session::context::QueryContext;

#[allow(unused)]
async fn query_and_expect(instance: &Instance, sql: &str, expected: &str) {
    let request = Request::Query(QueryRequest {
        query: Some(Query::Sql(sql.to_string())),
    });
    let output = GrpcQueryHandler::do_query(instance, request, QueryContext::arc())
        .await
        .unwrap();
    let OutputData::Stream(stream) = output.data else {
        unreachable!()
    };
    let recordbatches = RecordBatches::try_collect(stream).await.unwrap();
    let actual = recordbatches.pretty_print().unwrap();
    assert_eq!(actual, expected, "actual: {}", actual);
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use api::v1::column::Values;
    use api::v1::column_data_type_extension::TypeExt;
    use api::v1::ddl_request::Expr as DdlExpr;
    use api::v1::greptime_request::Request;
    use api::v1::helper::{field_column_schema, row, tag_column_schema, time_index_column_schema};
    use api::v1::meta::{ProcedureDetailResponse, ReconcileRequest, ReconcileResponse};
    use api::v1::query_request::Query;
    use api::v1::region::QueryRequest as RegionQueryRequest;
    use api::v1::{
        AddColumn, AddColumns, AlterTableExpr, Column, ColumnDataType, ColumnDataTypeExtension,
        ColumnDef, CreateDatabaseExpr, CreateTableExpr, DdlRequest, DeleteRequest, DeleteRequests,
        DropTableExpr, InsertIntoPlan, InsertRequest, InsertRequests, QueryRequest, SemanticType,
        VectorTypeExtension, alter_table_expr,
    };
    use auth::{
        DefaultPermissionChecker, Identity, Password, PermissionCheckerRef, UserProvider,
        static_user_provider_from_option,
    };
    use catalog::process_manager::ProcessManager;
    use client::OutputData;
    use common_base::Plugins;
    use common_catalog::consts::{
        DEFAULT_CATALOG_NAME, DEFAULT_PRIVATE_SCHEMA_NAME, MITO_ENGINE,
        SEMANTIC_RELATIONSHIPS_DECLARED_TABLE_NAME,
    };
    use common_meta::cache::LayeredCacheRegistryBuilder;
    use common_meta::procedure_executor::{
        ExecutorContext, ProcedureExecutor, ProcedureExecutorRef,
    };
    use common_meta::rpc::ddl::{DdlTask, SubmitDdlTaskRequest, SubmitDdlTaskResponse};
    use common_meta::rpc::procedure::{
        MigrateRegionRequest, MigrateRegionResponse, ProcedureStateResponse,
    };
    use common_meta::rpc::router::region_distribution;
    use common_query::Output;
    use common_query::logical_plan::breakup_insert_plan;
    use common_recordbatch::RecordBatches;
    use frontend::instance::Instance;
    use frontend::instance::builder::FrontendBuilder;
    use query::parser::QueryLanguageParser;
    use query::query_engine::DefaultSerializer;
    use rstest::rstest;
    use rstest_reuse::apply;
    use servers::http::prom_store::PHYSICAL_TABLE_PARAM;
    use servers::query_handler::grpc::GrpcQueryHandler;
    use session::context::{QueryContext, QueryContextBuilder, QueryContextRef};
    use store_api::mito_engine_options::TWCS_TIME_WINDOW;
    use store_api::storage::RegionId;
    use substrait::{DFLogicalSubstraitConvertor, SubstraitPlan};
    use tokio::sync::oneshot;

    use super::*;
    use crate::standalone::{GreptimeDbStandalone, GreptimeDbStandaloneBuilder};
    use crate::test_util::{execute_sql, execute_sql_and_expect};
    use crate::tests;
    use crate::tests::MockDistributedInstance;
    use crate::tests::test_util::{MockInstance, both_instances_cases, distributed, standalone};

    #[tokio::test(flavor = "multi_thread")]
    async fn test_distributed_handle_ddl_request() {
        common_telemetry::init_default_ut_logging();
        let instance =
            tests::create_distributed_instance("test_distributed_handle_ddl_request").await;

        test_handle_ddl_request(instance.frontend().as_ref()).await;

        verify_table_is_dropped(&instance).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_handle_ddl_request() {
        let standalone = GreptimeDbStandaloneBuilder::new("test_standalone_handle_ddl_request")
            .build()
            .await;
        let instance = standalone.fe_instance();

        test_handle_ddl_request(instance.as_ref()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_distributed_handle_multi_ddl_request() {
        common_telemetry::init_default_ut_logging();
        let instance =
            tests::create_distributed_instance("test_distributed_handle_multi_ddl_request").await;

        test_handle_multi_ddl_request(instance.frontend().as_ref()).await;

        verify_table_is_dropped(&instance).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_handle_multi_ddl_request() {
        let standalone =
            GreptimeDbStandaloneBuilder::new("test_standalone_handle_multi_ddl_request")
                .build()
                .await;
        let instance = standalone.fe_instance();

        test_handle_multi_ddl_request(instance.as_ref()).await;
    }

    async fn query(instance: &Instance, request: Request) -> Output {
        GrpcQueryHandler::do_query(instance, request, QueryContext::arc())
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_grpc_insert_into_plan_rejects_readonly_user() {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(DefaultPermissionChecker::arc());

        let standalone =
            GreptimeDbStandaloneBuilder::new("test_grpc_insert_into_plan_rejects_readonly_user")
                .with_plugin(plugins)
                .build()
                .await;
        let instance = standalone.fe_instance();
        let table_name = "grpc_insert_into_plan_auth";

        create_table(
            instance,
            format!("CREATE TABLE {table_name} (host STRING, val DOUBLE, ts TIMESTAMP TIME INDEX)"),
        )
        .await;

        let stmt = QueryLanguageParser::parse_sql(
            &format!("INSERT INTO {table_name} VALUES ('readonly-bypass', 42.0, 1000)"),
            &QueryContext::arc(),
        )
        .unwrap();
        let plan = instance
            .statement_executor()
            .plan(&stmt, QueryContext::arc())
            .await
            .unwrap();
        let (table_name, insert_plan) = breakup_insert_plan(&plan, "greptime", "public").unwrap();
        let logical_plan = DFLogicalSubstraitConvertor
            .encode(&insert_plan, DefaultSerializer)
            .unwrap()
            .to_vec();

        let request = Request::Query(QueryRequest {
            query: Some(Query::InsertIntoPlan(InsertIntoPlan {
                table_name: Some(table_name),
                logical_plan,
            })),
        });
        let ctx = QueryContext::arc();
        let provider =
            static_user_provider_from_option("static_user_provider:cmd:readonly:ro=readonly_pwd")
                .unwrap();
        let readonly_user = provider
            .authenticate(
                Identity::UserId("readonly", None),
                Password::PlainText("readonly_pwd".to_string().into()),
            )
            .await
            .unwrap();
        ctx.set_current_user(readonly_user);

        let err = GrpcQueryHandler::do_query(instance.as_ref(), request, ctx)
            .await
            .unwrap_err();
        let err_msg = format!("{err:?}");
        assert!(
            err_msg.contains("not authorized"),
            "unexpected error: {err_msg}"
        );

        query_and_expect(
            instance,
            "SELECT count(*) FROM grpc_insert_into_plan_auth",
            "\
+----------+
| count(*) |
+----------+
| 0        |
+----------+",
        )
        .await;
    }

    async fn test_handle_multi_ddl_request(instance: &Instance) {
        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::CreateDatabase(CreateDatabaseExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                create_if_not_exists: true,
                options: Default::default(),
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(1)));

        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::CreateTable(CreateTableExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                table_name: "table_created_through_grpc".to_string(),
                column_defs: vec![
                    ColumnDef {
                        name: "a".to_string(),
                        data_type: ColumnDataType::String as _,
                        is_nullable: true,
                        default_constraint: vec![],
                        semantic_type: SemanticType::Field as i32,
                        ..Default::default()
                    },
                    ColumnDef {
                        name: "ts".to_string(),
                        data_type: ColumnDataType::TimestampMillisecond as _,
                        is_nullable: false,
                        default_constraint: vec![],
                        semantic_type: SemanticType::Timestamp as i32,
                        ..Default::default()
                    },
                ],
                time_index: "ts".to_string(),
                engine: MITO_ENGINE.to_string(),
                ..Default::default()
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(0)));

        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::AlterTable(AlterTableExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                table_name: "table_created_through_grpc".to_string(),
                kind: Some(alter_table_expr::Kind::AddColumns(AddColumns {
                    add_columns: vec![
                        AddColumn {
                            column_def: Some(ColumnDef {
                                name: "b".to_string(),
                                data_type: ColumnDataType::Int32 as _,
                                is_nullable: true,
                                default_constraint: vec![],
                                semantic_type: SemanticType::Field as i32,
                                ..Default::default()
                            }),
                            location: None,
                            add_if_not_exists: true,
                        },
                        AddColumn {
                            column_def: Some(ColumnDef {
                                name: "a".to_string(),
                                data_type: ColumnDataType::String as _,
                                is_nullable: true,
                                default_constraint: vec![],
                                semantic_type: SemanticType::Field as i32,
                                ..Default::default()
                            }),
                            location: None,
                            add_if_not_exists: true,
                        },
                    ],
                })),
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(0)));

        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::AlterTable(AlterTableExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                table_name: "table_created_through_grpc".to_string(),
                kind: Some(alter_table_expr::Kind::AddColumns(AddColumns {
                    add_columns: vec![
                        AddColumn {
                            column_def: Some(ColumnDef {
                                name: "c".to_string(),
                                data_type: ColumnDataType::Int32 as _,
                                is_nullable: true,
                                default_constraint: vec![],
                                semantic_type: SemanticType::Field as i32,
                                ..Default::default()
                            }),
                            location: None,
                            add_if_not_exists: true,
                        },
                        AddColumn {
                            column_def: Some(ColumnDef {
                                name: "d".to_string(),
                                data_type: ColumnDataType::Int32 as _,
                                is_nullable: true,
                                default_constraint: vec![],
                                semantic_type: SemanticType::Field as i32,
                                ..Default::default()
                            }),
                            location: None,
                            add_if_not_exists: true,
                        },
                    ],
                })),
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(0)));

        let request = Request::Query(QueryRequest {
            query: Some(Query::Sql("INSERT INTO database_created_through_grpc.table_created_through_grpc (a, b, c, d, ts) VALUES ('s', 1, 1, 1, 1672816466000)".to_string()))
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(1)));

        let sql = "SELECT ts, a, b FROM database_created_through_grpc.table_created_through_grpc";
        let expected = "\
+---------------------+---+---+
| ts                  | a | b |
+---------------------+---+---+
| 2023-01-04T07:14:26 | s | 1 |
+---------------------+---+---+";
        query_and_expect(instance, sql, expected).await;

        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::DropTable(DropTableExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                table_name: "table_created_through_grpc".to_string(),
                ..Default::default()
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(0)));
    }

    async fn test_handle_ddl_request(instance: &Instance) {
        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::CreateDatabase(CreateDatabaseExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                create_if_not_exists: true,
                options: Default::default(),
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(1)));

        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::CreateTable(CreateTableExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                table_name: "table_created_through_grpc".to_string(),
                column_defs: vec![
                    ColumnDef {
                        name: "a".to_string(),
                        data_type: ColumnDataType::String as _,
                        is_nullable: true,
                        default_constraint: vec![],
                        semantic_type: SemanticType::Field as i32,
                        ..Default::default()
                    },
                    ColumnDef {
                        name: "ts".to_string(),
                        data_type: ColumnDataType::TimestampMillisecond as _,
                        is_nullable: false,
                        default_constraint: vec![],
                        semantic_type: SemanticType::Timestamp as i32,
                        ..Default::default()
                    },
                ],
                time_index: "ts".to_string(),
                engine: MITO_ENGINE.to_string(),
                ..Default::default()
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(0)));

        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::AlterTable(AlterTableExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                table_name: "table_created_through_grpc".to_string(),
                kind: Some(alter_table_expr::Kind::AddColumns(AddColumns {
                    add_columns: vec![AddColumn {
                        column_def: Some(ColumnDef {
                            name: "b".to_string(),
                            data_type: ColumnDataType::Int32 as _,
                            is_nullable: true,
                            default_constraint: vec![],
                            semantic_type: SemanticType::Field as i32,
                            ..Default::default()
                        }),
                        location: None,
                        add_if_not_exists: false,
                    }],
                })),
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(0)));

        let request = Request::Query(QueryRequest {
            query: Some(Query::Sql("INSERT INTO database_created_through_grpc.table_created_through_grpc (a, b, ts) VALUES ('s', 1, 1672816466000)".to_string()))
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(1)));

        let sql = "SELECT ts, a, b FROM database_created_through_grpc.table_created_through_grpc";
        let expected = "\
+---------------------+---+---+
| ts                  | a | b |
+---------------------+---+---+
| 2023-01-04T07:14:26 | s | 1 |
+---------------------+---+---+";
        query_and_expect(instance, sql, expected).await;

        let request = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::DropTable(DropTableExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "database_created_through_grpc".to_string(),
                table_name: "table_created_through_grpc".to_string(),
                ..Default::default()
            })),
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(0)));
    }

    async fn verify_table_is_dropped(instance: &MockDistributedInstance) {
        assert!(
            instance
                .frontend()
                .catalog_manager()
                .table(
                    "greptime",
                    "database_created_through_grpc",
                    "table_created_through_grpc",
                    None,
                )
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_distributed_insert_delete_and_query() {
        common_telemetry::init_default_ut_logging();

        let instance =
            tests::create_distributed_instance("test_distributed_insert_delete_and_query").await;
        let frontend = instance.frontend();
        let frontend = frontend.as_ref();

        let table_name = "my_dist_table";
        let sql = format!(
            r"
CREATE TABLE {table_name} (
    a INT,
    b STRING,
    c JSON,
    d VECTOR(3),
    ts TIMESTAMP,
    TIME INDEX (ts),
    PRIMARY KEY (a, b, c)
) PARTITION ON COLUMNS(a) (
    a < 10,
    a >= 10 AND a < 20,
    a >= 20 AND a < 50,
    a >= 50
)"
        );
        create_table(frontend, sql).await;

        test_insert_delete_and_query_on_existing_table(frontend, table_name).await;

        verify_data_distribution(
            &instance,
            table_name,
            HashMap::from([
                (
                    0u32,
                    "\
+---------------------+---+-------------------+
| ts                  | a | b                 |
+---------------------+---+-------------------+
| 2023-01-01T07:26:12 | 1 | ts: 1672557972000 |
| 2023-01-01T07:26:15 | 4 | ts: 1672557975000 |
| 2023-01-01T07:26:16 | 5 | ts: 1672557976000 |
| 2023-01-01T07:26:17 |   | ts: 1672557977000 |
+---------------------+---+-------------------+",
                ),
                (
                    1u32,
                    "\
+---------------------+----+-------------------+
| ts                  | a  | b                 |
+---------------------+----+-------------------+
| 2023-01-01T07:26:18 | 11 | ts: 1672557978000 |
+---------------------+----+-------------------+",
                ),
                (
                    2u32,
                    "\
+---------------------+----+-------------------+
| ts                  | a  | b                 |
+---------------------+----+-------------------+
| 2023-01-01T07:26:20 | 20 | ts: 1672557980000 |
| 2023-01-01T07:26:21 | 21 | ts: 1672557981000 |
| 2023-01-01T07:26:23 | 23 | ts: 1672557983000 |
+---------------------+----+-------------------+",
                ),
                (
                    3u32,
                    "\
+---------------------+----+-------------------+
| ts                  | a  | b                 |
+---------------------+----+-------------------+
| 2023-01-01T07:26:24 | 50 | ts: 1672557984000 |
| 2023-01-01T07:26:25 | 51 | ts: 1672557985000 |
+---------------------+----+-------------------+",
                ),
            ]),
        )
        .await;

        test_insert_delete_and_query_on_auto_created_table(frontend).await;

        // Auto created table has only one region.
        verify_data_distribution(
            &instance,
            "auto_created_table",
            HashMap::from([(
                0u32,
                "\
+---------------------+---+---+
| ts                  | a | b |
+---------------------+---+---+
| 2023-01-01T07:26:16 |   |   |
| 2023-01-01T07:26:17 | 6 |   |
| 2023-01-01T07:26:18 |   | x |
| 2023-01-01T07:26:20 |   | z |
+---------------------+---+---+",
            )]),
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_insert_and_query() {
        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new("test_standalone_insert_and_query")
            .build()
            .await;
        let instance = standalone.fe_instance();

        let table_name = "my_table";
        let sql = format!(
            "CREATE TABLE {table_name} (a INT, b STRING, c JSON, ts TIMESTAMP, TIME INDEX (ts), PRIMARY KEY (a, b, c))"
        );
        create_table(instance, sql).await;

        test_insert_delete_and_query_on_existing_table(instance, table_name).await;

        test_insert_delete_and_query_on_auto_created_table(instance).await
    }

    async fn create_table(frontend: &Instance, sql: String) {
        let request = Request::Query(QueryRequest {
            query: Some(Query::Sql(sql)),
        });
        let output = query(frontend, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(0)));
    }

    async fn test_insert_delete_and_query_on_existing_table(instance: &Instance, table_name: &str) {
        let timestamp_millisecond_values = vec![
            1672557972000,
            1672557973000,
            1672557974000,
            1672557975000,
            1672557976000,
            1672557977000,
            1672557978000,
            1672557979000,
            1672557980000,
            1672557981000,
            1672557982000,
            1672557983000,
            1672557984000,
            1672557985000,
            1672557986000,
            1672557987000,
        ];
        let json_strings = vec![
            r#"{ "id": 1, "name": "Alice", "age": 30, "active": true }"#.to_string(),
            r#"{ "id": 2, "name": "Bob", "balance": 1234.56, "active": false }"#.to_string(),
            r#"{ "id": 3, "tags": ["rust", "testing", "json"], "age": 28 }"#.to_string(),
            r#"{ "id": 4, "metadata": { "created_at": "2024-10-30T12:00:00Z", "status": "inactive" } }"#.to_string(),
            r#"{ "id": 5, "name": null, "phone": "+1234567890" }"#.to_string(),
            r#"{ "id": 6, "height": 5.9, "weight": 72.5, "active": true }"#.to_string(),
            r#"{ "id": 7, "languages": ["English", "Spanish"], "age": 29 }"#.to_string(),
            r#"{ "id": 8, "contact": { "email": "hank@example.com", "phone": "+0987654321" } }"#.to_string(),
            r#"{ "id": 9, "preferences": { "notifications": true, "theme": "dark" } }"#.to_string(),
            r#"{ "id": 10, "scores": [88, 92, 76], "active": false }"#.to_string(),
            r#"{ "id": 11, "birthday": "1996-07-20", "location": { "city": "New York", "zip": "10001" } }"#.to_string(),
            r#"{ "id": 12, "subscription": { "type": "premium", "expires": "2025-01-01" } }"#.to_string(),
            r#"{ "id": 13, "settings": { "volume": 0.8, "brightness": 0.6 }, "active": true }"#.to_string(),
            r#"{ "id": 14, "notes": ["first note", "second note"], "priority": 1 }"#.to_string(),
            r#"{ "id": 15, "transactions": [{ "amount": 500, "date": "2024-01-01" }, { "amount": -200, "date": "2024-02-01" }] }"#.to_string(),
            r#"{ "id": 16, "transactions": [{ "amount": 500, "date": "2024-01-01" }] }"#.to_string(),
        ];
        let vector_values = [
            [1.0f32, 2.0, 3.0],
            [4.0, 5.0, 6.0],
            [7.0, 8.0, 9.0],
            [10.0, 11.0, 12.0],
            [13.0, 14.0, 15.0],
            [16.0, 17.0, 18.0],
            [19.0, 20.0, 21.0],
            [22.0, 23.0, 24.0],
            [25.0, 26.0, 27.0],
            [28.0, 29.0, 30.0],
            [31.0, 32.0, 33.0],
            [34.0, 35.0, 36.0],
            [37.0, 38.0, 39.0],
            [40.0, 41.0, 42.0],
            [43.0, 44.0, 45.0],
            [46.0, 47.0, 48.0],
        ]
        .iter()
        .map(|x| x.iter().flat_map(|&f| f.to_le_bytes()).collect::<Vec<u8>>())
        .collect::<Vec<_>>();

        let insert = InsertRequest {
            table_name: table_name.to_string(),
            columns: vec![
                Column {
                    column_name: "a".to_string(),
                    values: Some(Values {
                        i32_values: vec![1, 2, 3, 4, 5, 11, 12, 20, 21, 22, 23, 50, 51, 52, 53],
                        ..Default::default()
                    }),
                    null_mask: vec![32, 0],
                    semantic_type: SemanticType::Tag as i32,
                    datatype: ColumnDataType::Int32 as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "b".to_string(),
                    values: Some(Values {
                        string_values: timestamp_millisecond_values
                            .iter()
                            .map(|x| format!("ts: {x}"))
                            .collect(),
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Tag as i32,
                    datatype: ColumnDataType::String as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "c".to_string(),
                    values: Some(Values {
                        string_values: json_strings,
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Tag as i32,
                    datatype: ColumnDataType::Json as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "d".to_string(),
                    values: Some(Values {
                        binary_values: vector_values.clone(),
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Field as i32,
                    datatype: ColumnDataType::Vector as i32,
                    datatype_extension: Some(ColumnDataTypeExtension {
                        type_ext: Some(TypeExt::VectorType(VectorTypeExtension { dim: 3 })),
                    }),
                    ..Default::default()
                },
                Column {
                    column_name: "ts".to_string(),
                    values: Some(Values {
                        timestamp_millisecond_values,
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Timestamp as i32,
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    ..Default::default()
                },
            ],
            row_count: 16,
        };
        let output = query(
            instance,
            Request::Inserts(InsertRequests {
                inserts: vec![insert],
            }),
        )
        .await;
        assert!(matches!(output.data, OutputData::AffectedRows(16)));

        let request = Request::Query(QueryRequest {
            query: Some(Query::Sql(format!(
                "SELECT ts, a, b, json_to_string(c) as c, d FROM {table_name} ORDER BY ts"
            ))),
        });
        let output = query(instance, request.clone()).await;
        let OutputData::Stream(stream) = output.data else {
            unreachable!()
        };
        let recordbatches = RecordBatches::try_collect(stream).await.unwrap();
        let expected = r#"+---------------------+----+-------------------+---------------------------------------------------------------------------------------------------+--------------------------+
| ts                  | a  | b                 | c                                                                                                 | d                        |
+---------------------+----+-------------------+---------------------------------------------------------------------------------------------------+--------------------------+
| 2023-01-01T07:26:12 | 1  | ts: 1672557972000 | {"active":true,"age":30,"id":1,"name":"Alice"}                                                    | 0000803f0000004000004040 |
| 2023-01-01T07:26:13 | 2  | ts: 1672557973000 | {"active":false,"balance":1234.56,"id":2,"name":"Bob"}                                            | 000080400000a0400000c040 |
| 2023-01-01T07:26:14 | 3  | ts: 1672557974000 | {"age":28,"id":3,"tags":["rust","testing","json"]}                                                | 0000e0400000004100001041 |
| 2023-01-01T07:26:15 | 4  | ts: 1672557975000 | {"id":4,"metadata":{"created_at":"2024-10-30T12:00:00Z","status":"inactive"}}                     | 000020410000304100004041 |
| 2023-01-01T07:26:16 | 5  | ts: 1672557976000 | {"id":5,"name":null,"phone":"+1234567890"}                                                        | 000050410000604100007041 |
| 2023-01-01T07:26:17 |    | ts: 1672557977000 | {"active":true,"height":5.9,"id":6,"weight":72.5}                                                 | 000080410000884100009041 |
| 2023-01-01T07:26:18 | 11 | ts: 1672557978000 | {"age":29,"id":7,"languages":["English","Spanish"]}                                               | 000098410000a0410000a841 |
| 2023-01-01T07:26:19 | 12 | ts: 1672557979000 | {"contact":{"email":"hank@example.com","phone":"+0987654321"},"id":8}                             | 0000b0410000b8410000c041 |
| 2023-01-01T07:26:20 | 20 | ts: 1672557980000 | {"id":9,"preferences":{"notifications":true,"theme":"dark"}}                                      | 0000c8410000d0410000d841 |
| 2023-01-01T07:26:21 | 21 | ts: 1672557981000 | {"active":false,"id":10,"scores":[88,92,76]}                                                      | 0000e0410000e8410000f041 |
| 2023-01-01T07:26:22 | 22 | ts: 1672557982000 | {"birthday":"1996-07-20","id":11,"location":{"city":"New York","zip":"10001"}}                    | 0000f8410000004200000442 |
| 2023-01-01T07:26:23 | 23 | ts: 1672557983000 | {"id":12,"subscription":{"expires":"2025-01-01","type":"premium"}}                                | 0000084200000c4200001042 |
| 2023-01-01T07:26:24 | 50 | ts: 1672557984000 | {"active":true,"id":13,"settings":{"brightness":0.6,"volume":0.8}}                                | 000014420000184200001c42 |
| 2023-01-01T07:26:25 | 51 | ts: 1672557985000 | {"id":14,"notes":["first note","second note"],"priority":1}                                       | 000020420000244200002842 |
| 2023-01-01T07:26:26 | 52 | ts: 1672557986000 | {"id":15,"transactions":[{"amount":500,"date":"2024-01-01"},{"amount":-200,"date":"2024-02-01"}]} | 00002c420000304200003442 |
| 2023-01-01T07:26:27 | 53 | ts: 1672557987000 | {"id":16,"transactions":[{"amount":500,"date":"2024-01-01"}]}                                     | 0000384200003c4200004042 |
+---------------------+----+-------------------+---------------------------------------------------------------------------------------------------+--------------------------+"#;
        similar_asserts::assert_eq!(recordbatches.pretty_print().unwrap(), expected);

        // Checks if the encoded vector values are as expected.
        let hex_repr_of_vector_values = vector_values.iter().map(hex::encode).collect::<Vec<_>>();
        assert_eq!(
            hex_repr_of_vector_values,
            vec![
                "0000803f0000004000004040",
                "000080400000a0400000c040",
                "0000e0400000004100001041",
                "000020410000304100004041",
                "000050410000604100007041",
                "000080410000884100009041",
                "000098410000a0410000a841",
                "0000b0410000b8410000c041",
                "0000c8410000d0410000d841",
                "0000e0410000e8410000f041",
                "0000f8410000004200000442",
                "0000084200000c4200001042",
                "000014420000184200001c42",
                "000020420000244200002842",
                "00002c420000304200003442",
                "0000384200003c4200004042",
            ]
        );

        let new_grpc_delete_request = |a, b, c, d, ts, row_count| DeleteRequest {
            table_name: table_name.to_string(),
            key_columns: vec![
                Column {
                    column_name: "a".to_string(),
                    semantic_type: SemanticType::Tag as i32,
                    values: Some(Values {
                        i32_values: a,
                        ..Default::default()
                    }),
                    datatype: ColumnDataType::Int32 as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "b".to_string(),
                    semantic_type: SemanticType::Tag as i32,
                    values: Some(Values {
                        string_values: b,
                        ..Default::default()
                    }),
                    datatype: ColumnDataType::String as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "c".to_string(),
                    values: Some(Values {
                        string_values: c,
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Tag as i32,
                    datatype: ColumnDataType::Json as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "d".to_string(),
                    values: Some(Values {
                        binary_values: d,
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Field as i32,
                    datatype: ColumnDataType::Vector as i32,
                    datatype_extension: Some(ColumnDataTypeExtension {
                        type_ext: Some(TypeExt::VectorType(VectorTypeExtension { dim: 3 })),
                    }),
                    ..Default::default()
                },
                Column {
                    column_name: "ts".to_string(),
                    semantic_type: SemanticType::Timestamp as i32,
                    values: Some(Values {
                        timestamp_millisecond_values: ts,
                        ..Default::default()
                    }),
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    ..Default::default()
                },
            ],
            row_count,
        };
        let delete1 = new_grpc_delete_request(
            vec![2, 12, 22, 52],
            vec![
                "ts: 1672557973000".to_string(),
                "ts: 1672557979000".to_string(),
                "ts: 1672557982000".to_string(),
                "ts: 1672557986000".to_string(),
            ],
            vec![
                r#"{ "id": 2, "name": "Bob", "balance": 1234.56, "active": false }"#.to_string(),
                r#"{ "id": 8, "contact": { "email": "hank@example.com", "phone": "+0987654321" } }"#.to_string(),
                r#"{ "id": 11, "birthday": "1996-07-20", "location": { "city": "New York", "zip": "10001" } }"#.to_string(),
                r#"{ "id": 15, "transactions": [{ "amount": 500, "date": "2024-01-01" }, { "amount": -200, "date": "2024-02-01" }] }"#.to_string(),
            ],
            vec![
                [4.0f32, 5.0, 6.0].iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<u8>>(),
                [22.0f32, 23.0, 24.0].iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<u8>>(),
                [31.0f32, 32.0, 33.0].iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<u8>>(),
                [43.0f32, 44.0, 45.0].iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<u8>>(),
            ],
            vec![1672557973000, 1672557979000, 1672557982000, 1672557986000],
            4,
        );
        let delete2 = new_grpc_delete_request(
            vec![3, 53],
            vec![
                "ts: 1672557974000".to_string(),
                "ts: 1672557987000".to_string(),
            ],
            vec![
                r#"{ "id": 3, "tags": ["rust", "testing", "json"], "age": 28 }"#.to_string(),
                r#"{ "id": 16, "transactions": [{ "amount": 500, "date": "2024-01-01" }] }"#
                    .to_string(),
            ],
            vec![
                [7.0f32, 8.0, 9.0]
                    .iter()
                    .flat_map(|f| f.to_le_bytes())
                    .collect::<Vec<u8>>(),
                [46.0f32, 47.0, 48.0]
                    .iter()
                    .flat_map(|f| f.to_le_bytes())
                    .collect::<Vec<u8>>(),
            ],
            vec![1672557974000, 1672557987000],
            2,
        );
        let output = query(
            instance,
            Request::Deletes(DeleteRequests {
                deletes: vec![delete1, delete2],
            }),
        )
        .await;
        assert!(matches!(output.data, OutputData::AffectedRows(6)));

        let output = query(instance, request).await;
        let OutputData::Stream(stream) = output.data else {
            unreachable!()
        };
        let recordbatches = RecordBatches::try_collect(stream).await.unwrap();
        let expected = r#"+---------------------+----+-------------------+-------------------------------------------------------------------------------+--------------------------+
| ts                  | a  | b                 | c                                                                             | d                        |
+---------------------+----+-------------------+-------------------------------------------------------------------------------+--------------------------+
| 2023-01-01T07:26:12 | 1  | ts: 1672557972000 | {"active":true,"age":30,"id":1,"name":"Alice"}                                | 0000803f0000004000004040 |
| 2023-01-01T07:26:15 | 4  | ts: 1672557975000 | {"id":4,"metadata":{"created_at":"2024-10-30T12:00:00Z","status":"inactive"}} | 000020410000304100004041 |
| 2023-01-01T07:26:16 | 5  | ts: 1672557976000 | {"id":5,"name":null,"phone":"+1234567890"}                                    | 000050410000604100007041 |
| 2023-01-01T07:26:17 |    | ts: 1672557977000 | {"active":true,"height":5.9,"id":6,"weight":72.5}                             | 000080410000884100009041 |
| 2023-01-01T07:26:18 | 11 | ts: 1672557978000 | {"age":29,"id":7,"languages":["English","Spanish"]}                           | 000098410000a0410000a841 |
| 2023-01-01T07:26:20 | 20 | ts: 1672557980000 | {"id":9,"preferences":{"notifications":true,"theme":"dark"}}                  | 0000c8410000d0410000d841 |
| 2023-01-01T07:26:21 | 21 | ts: 1672557981000 | {"active":false,"id":10,"scores":[88,92,76]}                                  | 0000e0410000e8410000f041 |
| 2023-01-01T07:26:23 | 23 | ts: 1672557983000 | {"id":12,"subscription":{"expires":"2025-01-01","type":"premium"}}            | 0000084200000c4200001042 |
| 2023-01-01T07:26:24 | 50 | ts: 1672557984000 | {"active":true,"id":13,"settings":{"brightness":0.6,"volume":0.8}}            | 000014420000184200001c42 |
| 2023-01-01T07:26:25 | 51 | ts: 1672557985000 | {"id":14,"notes":["first note","second note"],"priority":1}                   | 000020420000244200002842 |
+---------------------+----+-------------------+-------------------------------------------------------------------------------+--------------------------+"#;
        similar_asserts::assert_eq!(recordbatches.pretty_print().unwrap(), expected);
    }

    async fn verify_data_distribution(
        instance: &MockDistributedInstance,
        table_name: &str,
        expected_distribution: HashMap<u32, &str>,
    ) {
        let table = instance
            .frontend()
            .catalog_manager()
            .table("greptime", "public", table_name, None)
            .await
            .unwrap()
            .unwrap();
        let table_id = table.table_info().ident.table_id;
        let table_route_value = instance
            .table_metadata_manager()
            .table_route_manager()
            .table_route_storage()
            .get(table_id)
            .await
            .unwrap()
            .unwrap();

        let region_to_dn_map = region_distribution(
            table_route_value
                .region_routes()
                .expect("physical table route"),
        )
        .iter()
        .map(|(k, v)| (v.leader_regions[0], *k))
        .collect::<HashMap<u32, u64>>();
        assert!(region_to_dn_map.len() <= instance.datanodes().len());

        let stmt = QueryLanguageParser::parse_sql(
            &format!("SELECT ts, a, b FROM {table_name} ORDER BY ts"),
            &QueryContext::arc(),
        )
        .unwrap();
        let plan = instance
            .frontend()
            .statement_executor()
            .plan(&stmt, QueryContext::arc())
            .await
            .unwrap();
        let plan = DFLogicalSubstraitConvertor
            .encode(&plan, DefaultSerializer)
            .unwrap();

        for (region, dn) in region_to_dn_map.iter() {
            let region_server = instance.datanodes().get(dn).unwrap().region_server();

            let region_id = RegionId::new(table_id, *region);

            let stream = region_server
                .handle_remote_read(
                    RegionQueryRequest {
                        region_id: region_id.as_u64(),
                        plan: plan.to_vec(),
                        ..Default::default()
                    },
                    QueryContext::arc(),
                )
                .await
                .unwrap();

            let recordbatches = RecordBatches::try_collect(stream).await.unwrap();
            let actual = recordbatches.pretty_print().unwrap();

            let expected = expected_distribution.get(region).unwrap();
            assert_eq!(&actual, expected);
        }
    }

    async fn test_insert_delete_and_query_on_auto_created_table(instance: &Instance) {
        let insert = InsertRequest {
            table_name: "auto_created_table".to_string(),
            columns: vec![
                Column {
                    column_name: "a".to_string(),
                    values: Some(Values {
                        i32_values: vec![4, 6],
                        ..Default::default()
                    }),
                    null_mask: vec![2],
                    semantic_type: SemanticType::Field as i32,
                    datatype: ColumnDataType::Int32 as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "c".to_string(),
                    values: Some(Values {
                        string_values: vec![
                            r#"{ "id": 1, "name": "Alice", "age": 30, "active": true }"#
                                .to_string(),
                            r#"{ "id": 2, "name": "Bob", "balance": 1234.56, "active": false }"#
                                .to_string(),
                        ],
                        ..Default::default()
                    }),
                    null_mask: vec![2],
                    semantic_type: SemanticType::Field as i32,
                    datatype: ColumnDataType::Json as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "ts".to_string(),
                    values: Some(Values {
                        timestamp_millisecond_values: vec![
                            1672557975000,
                            1672557976000,
                            1672557977000,
                        ],
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Timestamp as i32,
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    ..Default::default()
                },
            ],
            row_count: 3,
        };

        // Test auto create not existed table upon insertion.
        let request = Request::Inserts(InsertRequests {
            inserts: vec![insert],
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(3)));

        let insert = InsertRequest {
            table_name: "auto_created_table".to_string(),
            columns: vec![
                Column {
                    column_name: "b".to_string(),
                    values: Some(Values {
                        string_values: vec!["x".to_string(), "z".to_string()],
                        ..Default::default()
                    }),
                    null_mask: vec![2],
                    semantic_type: SemanticType::Field as i32,
                    datatype: ColumnDataType::String as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "ts".to_string(),
                    values: Some(Values {
                        timestamp_millisecond_values: vec![
                            1672557978000,
                            1672557979000,
                            1672557980000,
                        ],
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Timestamp as i32,
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    ..Default::default()
                },
            ],
            row_count: 3,
        };

        // Test auto add not existed column upon insertion.
        let request = Request::Inserts(InsertRequests {
            inserts: vec![insert],
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(3)));

        let request = Request::Query(QueryRequest {
            query: Some(Query::Sql(
                "SELECT ts, a, b, json_to_string(c) as c FROM auto_created_table order by ts"
                    .to_string(),
            )),
        });
        let output = query(instance, request.clone()).await;
        let OutputData::Stream(stream) = output.data else {
            unreachable!()
        };
        let recordbatches = RecordBatches::try_collect(stream).await.unwrap();
        let expected = r#"+---------------------+---+---+--------------------------------------------------------+
| ts                  | a | b | c                                                      |
+---------------------+---+---+--------------------------------------------------------+
| 2023-01-01T07:26:15 | 4 |   | {"active":true,"age":30,"id":1,"name":"Alice"}         |
| 2023-01-01T07:26:16 |   |   |                                                        |
| 2023-01-01T07:26:17 | 6 |   | {"active":false,"balance":1234.56,"id":2,"name":"Bob"} |
| 2023-01-01T07:26:18 |   | x |                                                        |
| 2023-01-01T07:26:19 |   |   |                                                        |
| 2023-01-01T07:26:20 |   | z |                                                        |
+---------------------+---+---+--------------------------------------------------------+"#;
        similar_asserts::assert_eq!(recordbatches.pretty_print().unwrap(), expected);

        let delete = DeleteRequest {
            table_name: "auto_created_table".to_string(),
            key_columns: vec![Column {
                column_name: "ts".to_string(),
                values: Some(Values {
                    timestamp_millisecond_values: vec![1672557975000, 1672557979000],
                    ..Default::default()
                }),
                semantic_type: SemanticType::Timestamp as i32,
                datatype: ColumnDataType::TimestampMillisecond as i32,
                ..Default::default()
            }],
            row_count: 2,
        };

        let output = query(
            instance,
            Request::Deletes(DeleteRequests {
                deletes: vec![delete],
            }),
        )
        .await;
        assert!(matches!(output.data, OutputData::AffectedRows(2)));

        let output = query(instance, request).await;
        let OutputData::Stream(stream) = output.data else {
            unreachable!()
        };
        let recordbatches = RecordBatches::try_collect(stream).await.unwrap();
        let expected = r#"+---------------------+---+---+--------------------------------------------------------+
| ts                  | a | b | c                                                      |
+---------------------+---+---+--------------------------------------------------------+
| 2023-01-01T07:26:16 |   |   |                                                        |
| 2023-01-01T07:26:17 | 6 |   | {"active":false,"balance":1234.56,"id":2,"name":"Bob"} |
| 2023-01-01T07:26:18 |   | x |                                                        |
| 2023-01-01T07:26:20 |   | z |                                                        |
+---------------------+---+---+--------------------------------------------------------+"#;
        similar_asserts::assert_eq!(recordbatches.pretty_print().unwrap(), expected);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_promql_query() {
        let standalone = GreptimeDbStandaloneBuilder::new("test_standalone_promql_query")
            .build()
            .await;
        let instance = standalone.fe_instance();

        let table_name = "my_table";
        let sql = format!(
            "CREATE TABLE {table_name} (h string, a double, ts TIMESTAMP, TIME INDEX (ts), PRIMARY KEY(h))"
        );
        create_table(instance, sql).await;

        let insert = InsertRequest {
            table_name: table_name.to_string(),
            columns: vec![
                Column {
                    column_name: "h".to_string(),
                    values: Some(Values {
                        string_values: vec![
                            "t".to_string(),
                            "t".to_string(),
                            "t".to_string(),
                            "t".to_string(),
                            "t".to_string(),
                            "t".to_string(),
                            "t".to_string(),
                            "t".to_string(),
                        ],
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Tag as i32,
                    datatype: ColumnDataType::String as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "a".to_string(),
                    values: Some(Values {
                        f64_values: vec![1f64, 11f64, 20f64, 22f64, 50f64, 55f64, 99f64],
                        ..Default::default()
                    }),
                    null_mask: vec![4],
                    semantic_type: SemanticType::Field as i32,
                    datatype: ColumnDataType::Float64 as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "ts".to_string(),
                    values: Some(Values {
                        timestamp_millisecond_values: vec![
                            1672557972000,
                            1672557973000,
                            1672557974000,
                            1672557975000,
                            1672557976000,
                            1672557977000,
                            1672557978000,
                            1672557979000,
                        ],
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Timestamp as i32,
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    ..Default::default()
                },
            ],
            row_count: 8,
        };

        let request = Request::Inserts(InsertRequests {
            inserts: vec![insert],
        });
        let output = query(instance, request).await;
        assert!(matches!(output.data, OutputData::AffectedRows(8)));

        let request = Request::Query(QueryRequest {
            query: Some(Query::PromRangeQuery(api::v1::PromRangeQuery {
                query: "my_table".to_owned(),
                start: "1672557973".to_owned(),
                end: "1672557978".to_owned(),
                step: "1s".to_owned(),
                lookback: "5m".to_string(),
            })),
        });
        let output = query(instance, request).await;
        let OutputData::Stream(stream) = output.data else {
            unreachable!()
        };
        let recordbatches = RecordBatches::try_collect(stream).await.unwrap();
        let expected = "\
+---+------+---------------------+
| h | a    | ts                  |
+---+------+---------------------+
| t | 11.0 | 2023-01-01T07:26:13 |
| t |      | 2023-01-01T07:26:14 |
| t | 20.0 | 2023-01-01T07:26:15 |
| t | 22.0 | 2023-01-01T07:26:16 |
| t | 50.0 | 2023-01-01T07:26:17 |
| t | 55.0 | 2023-01-01T07:26:18 |
+---+------+---------------------+";
        assert_eq!(recordbatches.pretty_print().unwrap(), expected);
    }

    #[apply(both_instances_cases)]
    async fn test_extra_external_table_options(instance: Arc<dyn MockInstance>) {
        common_telemetry::init_default_ut_logging();
        let frontend = instance.frontend();
        let instance = frontend.as_ref();

        let insert = InsertRequest {
            table_name: "auto_created_table".to_string(),
            columns: vec![
                Column {
                    column_name: "a".to_string(),
                    values: Some(Values {
                        i32_values: vec![4, 6],
                        ..Default::default()
                    }),
                    null_mask: vec![2],
                    semantic_type: SemanticType::Field as i32,
                    datatype: ColumnDataType::Int32 as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "c".to_string(),
                    values: Some(Values {
                        string_values: vec![
                            r#"{ "id": 1, "name": "Alice", "age": 30, "active": true }"#
                                .to_string(),
                            r#"{ "id": 2, "name": "Bob", "balance": 1234.56, "active": false }"#
                                .to_string(),
                        ],
                        ..Default::default()
                    }),
                    null_mask: vec![2],
                    semantic_type: SemanticType::Field as i32,
                    datatype: ColumnDataType::Json as i32,
                    ..Default::default()
                },
                Column {
                    column_name: "ts".to_string(),
                    values: Some(Values {
                        timestamp_millisecond_values: vec![
                            1672557975000,
                            1672557976000,
                            1672557977000,
                        ],
                        ..Default::default()
                    }),
                    semantic_type: SemanticType::Timestamp as i32,
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    ..Default::default()
                },
            ],
            row_count: 3,
        };
        let request = Request::Inserts(InsertRequests {
            inserts: vec![insert],
        });

        let ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(TWCS_TIME_WINDOW.to_string(), "1d".to_string())
                .build(),
        );
        let output = GrpcQueryHandler::do_query(instance, request, ctx)
            .await
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(3)));

        let sql = "show create table auto_created_table";
        let expected = r#"+--------------------+---------------------------------------------------+
| Table              | Create Table                                      |
+--------------------+---------------------------------------------------+
| auto_created_table | CREATE TABLE IF NOT EXISTS "auto_created_table" ( |
|                    |   "a" INT NULL,                                   |
|                    |   "c" JSON NULL,                                  |
|                    |   "ts" TIMESTAMP(3) NOT NULL,                     |
|                    |   TIME INDEX ("ts")                               |
|                    | )                                                 |
|                    |                                                   |
|                    | ENGINE=mito                                       |
|                    | WITH(                                             |
|                    |   'comment' = 'Created on insertion',             |
|                    |   'compaction.twcs.time_window' = '1d',           |
|                    |   'compaction.type' = 'twcs'                      |
|                    | )                                                 |
+--------------------+---------------------------------------------------+"#;
        execute_sql_and_expect(&frontend, sql, expected).await;
    }

    fn declared_relationships_row_insert() -> Request {
        use api::v1::value::ValueData;
        use api::v1::{ColumnSchema, Row, RowInsertRequest, RowInsertRequests, Rows, Value};

        let string_column = |name: &str, semantic: SemanticType| ColumnSchema {
            column_name: name.to_string(),
            datatype: ColumnDataType::String as i32,
            semantic_type: semantic as i32,
            ..Default::default()
        };
        let string_value = |value: &str| Value {
            value_data: Some(ValueData::StringValue(value.to_string())),
        };
        let mut schema = vec![ColumnSchema {
            column_name: "observed_at".to_string(),
            datatype: ColumnDataType::TimestampMillisecond as i32,
            semantic_type: SemanticType::Timestamp as i32,
            ..Default::default()
        }];
        let mut values = vec![Value {
            value_data: Some(ValueData::TimestampMillisecondValue(1000)),
        }];
        for (tag, value) in [
            ("src_type", "service"),
            ("src_id", "frontend"),
            ("rel_type", "depends_on"),
            ("dst_type", "service"),
            ("dst_id", "users-db"),
            ("provenance", "declared"),
            ("scope", ""),
            ("generation_id", ""),
        ] {
            schema.push(string_column(tag, SemanticType::Tag));
            values.push(string_value(value));
        }

        Request::RowInserts(RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: SEMANTIC_RELATIONSHIPS_DECLARED_TABLE_NAME.to_string(),
                rows: Some(Rows {
                    schema,
                    rows: vec![Row { values }],
                }),
            }],
        })
    }

    async fn assert_declared_relationships_table_is_canonical(instance: &Instance) {
        let table = instance
            .catalog_manager()
            .table(
                DEFAULT_CATALOG_NAME,
                DEFAULT_PRIVATE_SCHEMA_NAME,
                SEMANTIC_RELATIONSHIPS_DECLARED_TABLE_NAME,
                None,
            )
            .await
            .unwrap()
            .expect("declared-edge table must exist");
        let table_info = table.table_info();
        assert_eq!(table_info.meta.schema.column_schemas().len(), 20);
        assert_eq!(
            table_info
                .meta
                .schema
                .timestamp_column()
                .map(|c| c.name.as_str()),
            Some("observed_at")
        );
        let primary_keys: Vec<&str> = table_info
            .meta
            .primary_key_indices
            .iter()
            .map(|idx| table_info.meta.schema.column_schemas()[*idx].name.as_str())
            .collect();
        assert_eq!(
            primary_keys,
            [
                "src_type",
                "src_id",
                "rel_type",
                "dst_type",
                "dst_id",
                "provenance",
                "scope",
                "generation_id",
            ]
        );
    }

    /// The declared-edge table's first gRPC write must create it with the
    /// canonical definition (never the request's shape), entering below the
    /// user-DDL guard that rejects generic CREATE against the reserved name.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_grpc_first_write_creates_declared_relationships_table() {
        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new("test_grpc_declared_first_write")
            .build()
            .await;
        let instance = standalone.fe_instance();

        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_PRIVATE_SCHEMA_NAME,
        ));
        let output =
            GrpcQueryHandler::do_query(instance.as_ref(), declared_relationships_row_insert(), ctx)
                .await
                .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(1)));

        assert_declared_relationships_table_is_canonical(instance).await;
    }

    /// The system-defined table is created regardless of the auto-create hint:
    /// its creation is a system action, not user auto-create.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_grpc_declared_relationships_bypasses_auto_create_hint() {
        use api::v1::value::ValueData;
        use api::v1::{ColumnSchema, Row, RowInsertRequest, RowInsertRequests, Rows, Value};

        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new("test_grpc_declared_no_auto_create")
            .build()
            .await;
        let instance = standalone.fe_instance();

        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_PRIVATE_SCHEMA_NAME);
        ctx.set_extension(table::requests::AUTO_CREATE_TABLE_KEY, "false");
        let ctx = Arc::new(ctx);

        let output = GrpcQueryHandler::do_query(
            instance.as_ref(),
            declared_relationships_row_insert(),
            ctx.clone(),
        )
        .await
        .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(1)));
        assert_declared_relationships_table_is_canonical(instance).await;

        // An ordinary table stays subject to the hint.
        let request = Request::RowInserts(RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: "ordinary_table".to_string(),
                rows: Some(Rows {
                    schema: vec![ColumnSchema {
                        column_name: "ts".to_string(),
                        datatype: ColumnDataType::TimestampMillisecond as i32,
                        semantic_type: SemanticType::Timestamp as i32,
                        ..Default::default()
                    }],
                    rows: vec![Row {
                        values: vec![Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(1000)),
                        }],
                    }],
                }),
            }],
        });
        let err = GrpcQueryHandler::do_query(instance.as_ref(), request, ctx)
            .await
            .unwrap_err();
        let msg = common_error::ext::ErrorExt::output_msg(&err);
        assert!(msg.contains("auto_create_table"), "unexpected error: {msg}");
    }

    /// With the `physical_table` hint, only protocol-generated sample columns are
    /// renamed to an existing table's columns; an explicit unknown field is not
    /// redirected to the table's single field.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_metric_row_inserts_reject_unknown_field_without_auto_create() {
        use api::v1::value::ValueData;

        common_telemetry::init_default_ut_logging();
        let standalone =
            GreptimeDbStandaloneBuilder::new("test_metric_unknown_field_no_auto_create")
                .build()
                .await;
        let instance = standalone.fe_instance();
        create_table(
            instance,
            r#"CREATE TABLE usage_physical (ts TIMESTAMP TIME INDEX, cpu_usage DOUBLE) ENGINE = metric WITH ("physical_metric_table" = "")"#.to_string(),
        )
        .await;
        create_table(
            instance,
            r#"CREATE TABLE usage_metric (ts TIMESTAMP TIME INDEX, cpu_usage DOUBLE, host STRING PRIMARY KEY) ENGINE = metric WITH ("on_physical_table" = "usage_physical")"#.to_string(),
        )
        .await;

        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, "public");
        ctx.set_extension(PHYSICAL_TABLE_PARAM, "usage_physical");
        ctx.set_extension(table::requests::AUTO_CREATE_TABLE_KEY, "false");
        let request = row_inserts(vec![api::v1::RowInsertRequest {
            table_name: "usage_metric".to_string(),
            rows: Some(api::v1::Rows {
                schema: vec![
                    time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
                    field_column_schema("memory_usage", ColumnDataType::Float64),
                    tag_column_schema("host", ColumnDataType::String),
                ],
                rows: vec![row(vec![
                    ValueData::TimestampMillisecondValue(1000),
                    ValueData::F64Value(1.0),
                    ValueData::StringValue("a".to_string()),
                ])],
            }),
        }]);
        let err = GrpcQueryHandler::do_query(instance.as_ref(), request, Arc::new(ctx))
            .await
            .unwrap_err();
        let msg = common_error::ext::ErrorExt::output_msg(&err);
        assert!(msg.contains("memory_usage"), "unexpected error: {msg}");

        execute_sql_and_expect(
            instance,
            "SELECT count(*) AS n FROM usage_metric",
            "\
+---+
| n |
+---+
| 0 |
+---+",
        )
        .await;
    }

    /// One row of `table` with a nanosecond timestamp, a value and string tags.
    fn metric_row_insert(
        table: &str,
        ts: i64,
        value: f64,
        tags: &[(&str, &str)],
    ) -> api::v1::RowInsertRequest {
        use api::v1::value::ValueData;
        use api::v1::{RowInsertRequest, Rows};

        let mut schema = vec![
            time_index_column_schema("greptime_timestamp", ColumnDataType::TimestampNanosecond),
            field_column_schema("greptime_value", ColumnDataType::Float64),
        ];
        let mut values = vec![
            ValueData::TimestampNanosecondValue(ts),
            ValueData::F64Value(value),
        ];
        for (name, value) in tags {
            schema.push(tag_column_schema(name, ColumnDataType::String));
            values.push(ValueData::StringValue(value.to_string()));
        }
        RowInsertRequest {
            table_name: table.to_string(),
            rows: Some(Rows {
                schema,
                rows: vec![row(values)],
            }),
        }
    }

    fn row_inserts(inserts: Vec<api::v1::RowInsertRequest>) -> Request {
        Request::RowInserts(api::v1::RowInsertRequests { inserts })
    }

    fn row_insert_ctx(physical_table: Option<&str>) -> QueryContextRef {
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, "public");
        if let Some(physical_table) = physical_table {
            ctx.set_extension(PHYSICAL_TABLE_PARAM, physical_table);
        }
        Arc::new(ctx)
    }

    async fn sorted_column_names(instance: &Instance, table: &str) -> Vec<String> {
        let table = instance
            .catalog_manager()
            .table(DEFAULT_CATALOG_NAME, "public", table, None)
            .await
            .unwrap()
            .unwrap();
        let mut names = table
            .table_info()
            .meta
            .schema
            .column_schemas()
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        names.sort_unstable();
        names
    }

    /// Holds the CREATE of `table` after the DDL executor's own existence check
    /// until the test releases it.
    struct CreateGate {
        table: String,
        started: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    }

    struct GatedProcedureExecutor {
        inner: ProcedureExecutorRef,
        gate: Mutex<Option<CreateGate>>,
    }

    #[async_trait::async_trait]
    impl ProcedureExecutor for GatedProcedureExecutor {
        async fn submit_ddl_task(
            &self,
            ctx: ExecutorContext,
            request: SubmitDdlTaskRequest,
        ) -> common_meta::error::Result<SubmitDdlTaskResponse> {
            let creates = match &request.task {
                DdlTask::CreateTable(task) => std::slice::from_ref(task),
                DdlTask::CreateLogicalTables(tasks) => tasks.as_slice(),
                _ => &[],
            };
            let gate = {
                let mut gate = self.gate.lock().unwrap();
                let gated = gate.as_ref().is_some_and(|gate| {
                    creates
                        .iter()
                        .any(|task| task.create_table.table_name == gate.table)
                });
                if gated { gate.take() } else { None }
            };
            if let Some(gate) = gate {
                gate.started.send(()).unwrap();
                gate.release.await.unwrap();
            }
            self.inner.submit_ddl_task(ctx, request).await
        }

        async fn migrate_region(
            &self,
            ctx: &ExecutorContext,
            request: MigrateRegionRequest,
        ) -> common_meta::error::Result<MigrateRegionResponse> {
            self.inner.migrate_region(ctx, request).await
        }

        async fn reconcile(
            &self,
            ctx: &ExecutorContext,
            request: ReconcileRequest,
        ) -> common_meta::error::Result<ReconcileResponse> {
            self.inner.reconcile(ctx, request).await
        }

        async fn query_procedure_state(
            &self,
            ctx: &ExecutorContext,
            pid: &str,
        ) -> common_meta::error::Result<ProcedureStateResponse> {
            self.inner.query_procedure_state(ctx, pid).await
        }

        async fn list_procedures(
            &self,
            ctx: &ExecutorContext,
        ) -> common_meta::error::Result<ProcedureDetailResponse> {
            self.inner.list_procedures(ctx).await
        }
    }

    /// Sends `losing` through a second frontend whose CREATE of `table` waits after
    /// the existence check until `winning` has created the table, and returns the
    /// result of the losing write.
    async fn write_after_losing_create(
        standalone: &GreptimeDbStandalone,
        table: &str,
        (losing, losing_ctx): (api::v1::RowInsertRequest, QueryContextRef),
        (winning, winning_ctx): (api::v1::RowInsertRequest, QueryContextRef),
    ) -> Output {
        let source = standalone.fe_instance();
        let (started, started_rx) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        let procedure_executor = Arc::new(GatedProcedureExecutor {
            inner: source.procedure_executor().clone(),
            gate: Mutex::new(Some(CreateGate {
                table: table.to_string(),
                started,
                release: release_rx,
            })),
        });
        let cache_registry = Arc::new(
            cache::with_default_composite_cache_registry(
                LayeredCacheRegistryBuilder::default().add_cache_registry(
                    cache::build_fundamental_cache_registry(standalone.kv_backend.clone()),
                ),
            )
            .unwrap()
            .build(),
        );
        let losing_frontend = FrontendBuilder::new(
            standalone.opts.frontend_options(),
            standalone.kv_backend.clone(),
            cache_registry,
            source.catalog_manager().clone(),
            source.node_manager().clone(),
            procedure_executor,
            Arc::new(ProcessManager::new("losing_create".into(), None)),
        )
        .try_build()
        .await
        .unwrap();

        let mut losing_write = tokio::spawn(async move {
            GrpcQueryHandler::do_query(&losing_frontend, row_inserts(vec![losing]), losing_ctx)
                .await
        });
        tokio::select! {
            _ = started_rx => {}
            result = &mut losing_write => panic!("the losing write finished before its CREATE: {result:?}"),
        }
        let output =
            GrpcQueryHandler::do_query(source.as_ref(), row_inserts(vec![winning]), winning_ctx)
                .await
                .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(1)));
        release.send(()).unwrap();
        losing_write.await.unwrap().unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_row_inserts_after_losing_create() {
        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new("test_row_inserts_after_losing_create")
            .build()
            .await;
        let output = write_after_losing_create(
            &standalone,
            "race_mito",
            (
                metric_row_insert("race_mito", 1_000_000_000, 1.0, &[("host", "a")]),
                row_insert_ctx(None),
            ),
            (
                metric_row_insert("race_mito", 2_000_000_000, 2.0, &[("region", "r")]),
                row_insert_ctx(None),
            ),
        )
        .await;
        assert!(matches!(output.data, OutputData::AffectedRows(1)));

        let expected = "\
+---------------------+----------------+------+--------+
| greptime_timestamp  | greptime_value | host | region |
+---------------------+----------------+------+--------+
| 1970-01-01T00:00:01 | 1.0            | a    |        |
| 1970-01-01T00:00:02 | 2.0            |      | r      |
+---------------------+----------------+------+--------+";
        execute_sql_and_expect(
            standalone.fe_instance(),
            "SELECT greptime_timestamp, greptime_value, host, region FROM race_mito ORDER BY greptime_timestamp",
            expected,
        )
        .await;
    }

    /// The winner creates the logical table on a nanosecond physical table while
    /// the losing write selected a millisecond one.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_metric_row_inserts_after_losing_create() {
        common_telemetry::init_default_ut_logging();
        let standalone =
            GreptimeDbStandaloneBuilder::new("test_metric_row_inserts_after_losing_create")
                .build()
                .await;
        let instance = standalone.fe_instance();
        for (table, precision) in [("race_physical_ms", 3), ("race_physical_ns", 9)] {
            execute_sql(
                instance,
                &format!(
                    "CREATE TABLE {table} (greptime_timestamp TIMESTAMP({precision}) NOT NULL, \
                     greptime_value DOUBLE NULL, TIME INDEX (greptime_timestamp)) \
                     ENGINE = metric WITH ('physical_metric_table' = 'true')"
                ),
            )
            .await;
        }
        let output = write_after_losing_create(
            &standalone,
            "race_metric",
            (
                metric_row_insert("race_metric", 1_000_000_123, 1.0, &[("host", "a")]),
                row_insert_ctx(Some("race_physical_ms")),
            ),
            (
                metric_row_insert("race_metric", 2_000_000_000, 2.0, &[("region", "r")]),
                row_insert_ctx(Some("race_physical_ns")),
            ),
        )
        .await;
        assert!(matches!(output.data, OutputData::AffectedRows(1)));

        // The losing row is converted once, to the winner's unit, so it keeps its nanoseconds.
        let expected = "\
+-------------------------------+----------------+------+--------+
| greptime_timestamp            | greptime_value | host | region |
+-------------------------------+----------------+------+--------+
| 1970-01-01T00:00:01.000000123 | 1.0            | a    |        |
| 1970-01-01T00:00:02           | 2.0            |      | r      |
+-------------------------------+----------------+------+--------+";
        execute_sql_and_expect(
            instance,
            "SELECT greptime_timestamp, greptime_value, host, region FROM race_metric ORDER BY greptime_timestamp",
            expected,
        )
        .await;
        assert_eq!(
            sorted_column_names(instance, "race_metric").await,
            ["greptime_timestamp", "greptime_value", "host", "region"]
        );
        assert_eq!(
            sorted_column_names(instance, "race_physical_ns").await,
            [
                "__table_id",
                "__tsid",
                "greptime_timestamp",
                "greptime_value",
                "host",
                "region"
            ]
        );
    }

    /// Three entries of one batch target the same new logical table, and the
    /// later ones bring overlapping new tags.
    #[apply(both_instances_cases)]
    async fn test_metric_row_inserts_repeated_new_table(instance: Arc<dyn MockInstance>) {
        let instance = instance.frontend();
        let request = row_inserts(vec![
            metric_row_insert("repeated_metric", 1_000_000_000, 1.0, &[("host", "a")]),
            metric_row_insert(
                "repeated_metric",
                2_000_000_000,
                2.0,
                &[("host", "b"), ("region", "r")],
            ),
            metric_row_insert(
                "repeated_metric",
                3_000_000_000,
                3.0,
                &[("region", "s"), ("zone", "z")],
            ),
        ]);
        let output = GrpcQueryHandler::do_query(
            instance.as_ref(),
            request,
            row_insert_ctx(Some("repeated_physical")),
        )
        .await
        .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(3)));

        let expected = "\
+---------------------+----------------+------+--------+------+
| greptime_timestamp  | greptime_value | host | region | zone |
+---------------------+----------------+------+--------+------+
| 1970-01-01T00:00:01 | 1.0            | a    |        |      |
| 1970-01-01T00:00:02 | 2.0            | b    | r      |      |
| 1970-01-01T00:00:03 | 3.0            |      | s      | z    |
+---------------------+----------------+------+--------+------+";
        execute_sql_and_expect(
            &instance,
            "SELECT greptime_timestamp, greptime_value, host, region, zone FROM repeated_metric ORDER BY greptime_timestamp",
            expected,
        )
        .await;
        assert_eq!(
            sorted_column_names(&instance, "repeated_metric").await,
            [
                "greptime_timestamp",
                "greptime_value",
                "host",
                "region",
                "zone"
            ]
        );
        assert_eq!(
            sorted_column_names(&instance, "repeated_physical").await,
            [
                "__table_id",
                "__tsid",
                "greptime_native_histogram",
                "greptime_timestamp",
                "greptime_value",
                "host",
                "region",
                "zone"
            ]
        );
    }

    /// Two entries of one batch need different new tags on an existing logical
    /// table. Both go into one ALTER, which may name each table once.
    #[apply(both_instances_cases)]
    async fn test_metric_row_inserts_existing_table_new_tags(instance: Arc<dyn MockInstance>) {
        let instance = instance.frontend();
        let ctx = row_insert_ctx(Some("existing_physical"));
        let requests = [
            vec![metric_row_insert(
                "existing_metric",
                1_000_000_000,
                1.0,
                &[("host", "a")],
            )],
            vec![
                metric_row_insert(
                    "existing_metric",
                    2_000_000_000,
                    2.0,
                    &[("host", "b"), ("region", "r")],
                ),
                metric_row_insert("existing_metric", 3_000_000_000, 3.0, &[("zone", "z")]),
            ],
        ];
        for request in requests {
            GrpcQueryHandler::do_query(instance.as_ref(), row_inserts(request), ctx.clone())
                .await
                .unwrap();
        }

        let expected = "\
+---------------------+----------------+------+--------+------+
| greptime_timestamp  | greptime_value | host | region | zone |
+---------------------+----------------+------+--------+------+
| 1970-01-01T00:00:01 | 1.0            | a    |        |      |
| 1970-01-01T00:00:02 | 2.0            | b    | r      |      |
| 1970-01-01T00:00:03 | 3.0            |      |        | z    |
+---------------------+----------------+------+--------+------+";
        execute_sql_and_expect(
            &instance,
            "SELECT greptime_timestamp, greptime_value, host, region, zone FROM existing_metric ORDER BY greptime_timestamp",
            expected,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_storage_option_upgrade_and_alter_collisions() {
        let standalone = GreptimeDbStandaloneBuilder::new(
            "test_standalone_storage_option_upgrade_and_alter_collisions",
        )
        .build()
        .await;
        let instance = standalone.fe_instance().clone();
        verify_storage_option_upgrade_and_alter_collisions(
            &instance,
            instance.table_metadata_manager(),
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_distributed_storage_option_upgrade_and_alter_collisions() {
        let cluster = tests::create_distributed_instance(
            "test_distributed_storage_option_upgrade_and_alter_collisions",
        )
        .await;
        let instance = cluster.frontend();
        verify_storage_option_upgrade_and_alter_collisions(
            &instance,
            cluster.table_metadata_manager(),
        )
        .await;
    }

    async fn verify_storage_option_upgrade_and_alter_collisions(
        instance: &Arc<Instance>,
        table_metadata_manager: &common_meta::key::TableMetadataManagerRef,
    ) {
        use std::collections::BTreeMap;

        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;
        use common_meta::key::schema_name::{SchemaNameKey, SchemaNameValue};
        use common_time::TimeToLive;

        use crate::test_util::try_execute_sql;

        // Upgrade regression: simulate a database created on a previous version via gRPC
        // with uppercase `"TTL": "instant"` stored as an inert extra_options entry.
        let schema_name = "legacy_upper_ttl_db";
        table_metadata_manager
            .schema_manager()
            .create(
                SchemaNameKey::new(DEFAULT_CATALOG_NAME, schema_name),
                Some(SchemaNameValue {
                    ttl: None,
                    extra_options: BTreeMap::from([("TTL".to_string(), "instant".to_string())]),
                    create_procedure_id: None,
                }),
                false,
            )
            .await
            .unwrap();

        execute_sql(
            instance,
            &format!("CREATE TABLE {schema_name}.t (ts TIMESTAMP TIME INDEX, v INT)"),
        )
        .await;
        execute_sql(
            instance,
            &format!("INSERT INTO {schema_name}.t VALUES (1000, 42)"),
        )
        .await;
        let expected_row = "\
+---------------------+----+
| ts                  | v  |
+---------------------+----+
| 1970-01-01T00:00:01 | 42 |
+---------------------+----+";
        execute_sql_and_expect(
            instance,
            &format!("SELECT ts, v FROM {schema_name}.t"),
            expected_row,
        )
        .await;

        execute_sql(
            instance,
            &format!(
                "CREATE TABLE {schema_name}.t_with_ttl (ts TIMESTAMP TIME INDEX, v INT) WITH (ttl = '7d')"
            ),
        )
        .await;
        let t_with_ttl = instance
            .catalog_manager()
            .table(DEFAULT_CATALOG_NAME, schema_name, "t_with_ttl", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            t_with_ttl.table_info().meta.options.ttl,
            Some(TimeToLive::from_humantime_or_str("7d").unwrap())
        );

        // ALTER TABLE SET case-collision regression across SQL and gRPC.
        execute_sql(
            instance,
            "CREATE TABLE alter_collision_t (k INT PRIMARY KEY, v INT, ts TIMESTAMP TIME INDEX) \
             WITH ('append_mode' = 'false', 'merge_mode' = 'last_non_null', 'ttl' = '30d')",
        )
        .await;

        for sql in [
            "ALTER TABLE alter_collision_t SET 'ttl' = '30d', 'TTL' = '1d'",
            "ALTER TABLE alter_collision_t SET 'APPEND_MODE' = 'true', 'append_mode' = 'false'",
        ] {
            let err = try_execute_sql(instance, sql).await.unwrap_err();
            assert_eq!(
                err.status_code(),
                StatusCode::InvalidArguments,
                "{sql}: {err}"
            );
            assert!(
                err.output_msg().contains("Duplicate option key"),
                "{sql}: {}",
                err.output_msg()
            );
        }

        let grpc_alter = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::AlterTable(AlterTableExpr {
                catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                schema_name: "public".to_string(),
                table_name: "alter_collision_t".to_string(),
                kind: Some(alter_table_expr::Kind::SetTableOptions(
                    api::v1::SetTableOptions {
                        table_options: vec![
                            api::v1::Option {
                                key: "APPEND_MODE".to_string(),
                                value: "true".to_string(),
                            },
                            api::v1::Option {
                                key: "append_mode".to_string(),
                                value: "false".to_string(),
                            },
                        ],
                    },
                )),
            })),
        });
        let err = GrpcQueryHandler::do_query(instance.as_ref(), grpc_alter, QueryContext::arc())
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert!(
            err.output_msg().contains("Duplicate option key"),
            "unexpected gRPC alter error: {}",
            err.output_msg()
        );

        let table = instance
            .catalog_manager()
            .table(DEFAULT_CATALOG_NAME, "public", "alter_collision_t", None)
            .await
            .unwrap()
            .unwrap();
        let options = &table.table_info().meta.options;
        assert_eq!(
            options.ttl,
            Some(TimeToLive::from_humantime_or_str("30d").unwrap())
        );
        assert_eq!(
            options.extra_options.get("append_mode").map(String::as_str),
            Some("false")
        );
        assert_eq!(
            options.extra_options.get("merge_mode").map(String::as_str),
            Some("last_non_null")
        );

        // Verify last_non_null merge behavior is still active on the Mito region.
        // Use current timestamps so flushed rows stay within the table's 30d TTL.
        let now_ms = common_time::util::current_time_millis();
        execute_sql(
            instance,
            &format!("INSERT INTO alter_collision_t VALUES (1, 10, {now_ms})"),
        )
        .await;
        execute_sql(
            instance,
            &format!("INSERT INTO alter_collision_t VALUES (1, NULL, {now_ms})"),
        )
        .await;
        let expected_merged = "\
+---+----+
| k | v  |
+---+----+
| 1 | 10 |
+---+----+";
        execute_sql_and_expect(
            instance,
            "SELECT k, v FROM alter_collision_t",
            expected_merged,
        )
        .await;

        // Combined ALTER TABLE SET with write_buffer_size + append_mode + preserve_row_sequence
        // must succeed end-to-end regardless of option order after BTreeMap canonicalization.
        execute_sql(
            instance,
            "ALTER TABLE alter_collision_t SET \
             'WRITE_BUFFER_SIZE' = '128MiB', \
             'APPEND_MODE' = 'True', \
             'PRESERVE_ROW_SEQUENCE' = 'TRUE'",
        )
        .await;
        let updated = instance
            .catalog_manager()
            .table(DEFAULT_CATALOG_NAME, "public", "alter_collision_t", None)
            .await
            .unwrap()
            .unwrap();
        let updated_opts = &updated.table_info().meta.options;
        assert_eq!(
            updated_opts.write_buffer_size,
            Some(common_base::readable_size::ReadableSize::mb(128))
        );
        assert_eq!(
            updated_opts
                .extra_options
                .get("append_mode")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            updated_opts
                .extra_options
                .get("preserve_row_sequence")
                .map(String::as_str),
            Some("true")
        );
        assert!(!updated_opts.extra_options.contains_key("merge_mode"));

        let next_ms = now_ms + 1000;
        execute_sql(
            instance,
            &format!("INSERT INTO alter_collision_t VALUES (2, 20, {next_ms})"),
        )
        .await;
        let expected_after_alter = "\
+---+----+
| k | v  |
+---+----+
| 1 | 10 |
| 2 | 20 |
+---+----+";
        execute_sql_and_expect(
            instance,
            "SELECT k, v FROM alter_collision_t ORDER BY k",
            expected_after_alter,
        )
        .await;

        // Direct gRPC CREATE DATABASE must reject append_mode=true combined with merge_mode.
        let invalid_db_req = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::CreateDatabase(CreateDatabaseExpr {
                catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                schema_name: "db_append_merge_conflict".to_string(),
                create_if_not_exists: false,
                options: HashMap::from([
                    ("APPEND_MODE".to_string(), "TrUe".to_string()),
                    ("MERGE_MODE".to_string(), "Last_Non_Null".to_string()),
                ]),
            })),
        });
        let err =
            GrpcQueryHandler::do_query(instance.as_ref(), invalid_db_req, QueryContext::arc())
                .await
                .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);

        // Direct gRPC CREATE DATABASE must not normalize table-only WRITE_BUFFER_SIZE
        // into an active database default that breaks subsequent CREATE TABLE calls.
        let table_only_db_req = Request::Ddl(DdlRequest {
            expr: Some(DdlExpr::CreateDatabase(CreateDatabaseExpr {
                catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                schema_name: "db_table_only_opt".to_string(),
                create_if_not_exists: false,
                options: HashMap::from([("WRITE_BUFFER_SIZE".to_string(), "invalid".to_string())]),
            })),
        });
        query(instance, table_only_db_req).await;
        execute_sql(
            instance,
            "CREATE TABLE db_table_only_opt.t (ts TIMESTAMP TIME INDEX, v INT)",
        )
        .await;

        // Direct gRPC CREATE TABLE with matching TWCS trigger aliases must succeed on datanodes;
        // conflicting values must be rejected.
        let make_twcs_create = |table_name: &str, active_val: &str| {
            Request::Ddl(DdlRequest {
                expr: Some(DdlExpr::CreateTable(CreateTableExpr {
                    catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                    schema_name: "public".to_string(),
                    table_name: table_name.to_string(),
                    column_defs: vec![
                        ColumnDef {
                            name: "v".to_string(),
                            data_type: ColumnDataType::Int32 as _,
                            is_nullable: true,
                            default_constraint: vec![],
                            semantic_type: SemanticType::Field as i32,
                            ..Default::default()
                        },
                        ColumnDef {
                            name: "ts".to_string(),
                            data_type: ColumnDataType::TimestampMillisecond as _,
                            is_nullable: false,
                            default_constraint: vec![],
                            semantic_type: SemanticType::Timestamp as i32,
                            ..Default::default()
                        },
                    ],
                    time_index: "ts".to_string(),
                    engine: MITO_ENGINE.to_string(),
                    table_options: HashMap::from([
                        ("compaction.type".to_string(), "TWCS".to_string()),
                        (
                            store_api::mito_engine_options::TWCS_TRIGGER_FILE_NUM.to_string(),
                            "4".to_string(),
                        ),
                        (
                            store_api::mito_engine_options::TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM
                                .to_ascii_uppercase(),
                            active_val.to_string(),
                        ),
                    ]),
                    ..Default::default()
                })),
            })
        };
        query(instance, make_twcs_create("twcs_alias_ok", "4")).await;
        let err = GrpcQueryHandler::do_query(
            instance.as_ref(),
            make_twcs_create("twcs_alias_conflict", "8"),
            QueryContext::arc(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }
}
