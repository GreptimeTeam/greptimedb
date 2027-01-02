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

pub use catalog_api::table_source::{DfTableSourceProvider, dummy_catalog, is_tql_discoverable};

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use cache::{build_fundamental_cache_registry, with_default_composite_cache_registry};
    use common_catalog::consts::DEFAULT_PRIVATE_SCHEMA_NAME;
    use common_error::ext::{BoxedError, ErrorExt};
    use common_error::status_code::StatusCode;
    use common_meta::cache::{CacheRegistryBuilder, LayeredCacheRegistryBuilder};
    use common_meta::ddl::test_util::create_table::test_create_table_task;
    use common_meta::key::TableMetadataManager;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_query::error::Result as QueryResult;
    use common_query::logical_plan::SubstraitPlanDecoder;
    use common_query::test_util::DummyDecoder;
    use datafusion::catalog::CatalogProviderList;
    use datafusion::common::TableReference;
    use datafusion::logical_expr::builder::LogicalTableSource;
    use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, col, lit};
    use session::context::{Channel, QueryContext};
    use table::metadata::TableType;

    use super::DfTableSourceProvider;
    use crate::CatalogManagerRef;
    use crate::error::Error;
    use crate::information_schema::NoopInformationExtension;
    use crate::kvbackend::KvBackendCatalogManagerBuilder;
    use crate::memory::MemoryCatalogManager;
    use crate::process_manager::ProcessManager;
    use crate::system_schema::visibility::{MetadataObject, MetadataVisibilityProvider};

    #[test]
    fn test_catalog_without_query_extensions() {
        let manager: CatalogManagerRef = MemoryCatalogManager::with_default_setup();
        assert!(manager.partition_rule_manager().is_none());
        assert!(manager.information_extension().is_none());
        assert!(matches!(
            manager.view_info_cache(),
            Err(Error::CastManager { .. })
        ));
    }

    #[test]
    fn test_validate_table_ref() {
        let query_ctx = Arc::new(QueryContext::with("greptime", "public"));

        let table_provider = DfTableSourceProvider::new(
            MemoryCatalogManager::with_default_setup(),
            true,
            query_ctx.clone(),
            DummyDecoder::arc(),
            true,
        );

        let table_ref = TableReference::bare("table_name");
        let result = table_provider.resolve_table_ref(table_ref);
        assert!(result.is_ok());

        let table_ref = TableReference::partial("public", "table_name");
        let result = table_provider.resolve_table_ref(table_ref);
        assert!(result.is_ok());

        let table_ref = TableReference::partial("wrong_schema", "table_name");
        let result = table_provider.resolve_table_ref(table_ref);
        assert!(result.is_ok());

        let table_ref = TableReference::full("greptime", "public", "table_name");
        let result = table_provider.resolve_table_ref(table_ref);
        assert!(result.is_ok());

        let table_ref = TableReference::full("wrong_catalog", "public", "table_name");
        let result = table_provider.resolve_table_ref(table_ref);
        assert!(result.is_err());

        let table_ref = TableReference::partial("information_schema", "columns");
        let result = table_provider.resolve_table_ref(table_ref);
        assert!(result.is_ok());

        let table_ref = TableReference::full("greptime", "information_schema", "columns");
        assert!(table_provider.resolve_table_ref(table_ref).is_ok());

        let table_ref = TableReference::full("dummy", "information_schema", "columns");
        assert!(table_provider.resolve_table_ref(table_ref).is_err());

        let table_ref = TableReference::full("greptime", "greptime_private", "columns");
        assert!(table_provider.resolve_table_ref(table_ref).is_ok());
    }

    struct MockDecoder {
        schema: &'static str,
        dependency: &'static str,
    }

    #[async_trait::async_trait]
    impl SubstraitPlanDecoder for MockDecoder {
        async fn decode(
            &self,
            _message: bytes::Bytes,
            catalog_list: Arc<dyn CatalogProviderList>,
            _optimize: bool,
        ) -> QueryResult<LogicalPlan> {
            let schema = catalog_list
                .catalog("greptime")
                .unwrap()
                .schema(self.schema)
                .unwrap();
            assert!(schema.table(self.dependency).await?.is_some());
            Ok(mock_plan())
        }
    }

    struct ViewVisibility;

    impl MetadataVisibilityProvider for ViewVisibility {
        fn is_visible(
            &self,
            ctx: &QueryContext,
            object: MetadataObject<'_>,
        ) -> std::result::Result<bool, BoxedError> {
            assert_eq!(ctx.extension("test_user"), Some("alice"));
            let MetadataObject::Table {
                catalog: "greptime",
                schema,
                table,
                ..
            } = object
            else {
                panic!("expected a table in greptime");
            };
            Ok(match (schema, table) {
                (_, "pg_class" | "tables" | "dashboard") => {
                    panic!("unexpected open-time check for {schema}.{table}")
                }
                ("pg_catalog", "pg_type") | ("information_schema", "build_info") => true,
                ("pg_catalog", "pg_roles")
                | ("information_schema", "process_list")
                | (DEFAULT_PRIVATE_SCHEMA_NAME, "alert_events") => false,
                _ => panic!("unexpected dependency {schema}.{table}"),
            })
        }
    }

    fn mock_plan() -> LogicalPlan {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]);
        let table_source = LogicalTableSource::new(SchemaRef::new(schema));

        let projection = None;

        let builder =
            LogicalPlanBuilder::scan("person", Arc::new(table_source), projection).unwrap();

        builder
            .filter(col("id").gt(lit(500)))
            .unwrap()
            .build()
            .unwrap()
    }

    fn view_catalog() -> (
        Arc<crate::kvbackend::KvBackendCatalogManager>,
        TableMetadataManager,
    ) {
        let backend = Arc::new(MemoryKvBackend::default());
        let layered_cache_builder = LayeredCacheRegistryBuilder::default()
            .add_cache_registry(CacheRegistryBuilder::default().build());
        let fundamental_cache_registry = build_fundamental_cache_registry(backend.clone());
        let layered_cache_registry = Arc::new(
            with_default_composite_cache_registry(
                layered_cache_builder.add_cache_registry(fundamental_cache_registry),
            )
            .unwrap()
            .build(),
        );

        let catalog_manager = KvBackendCatalogManagerBuilder::new(
            Arc::new(NoopInformationExtension),
            backend.clone(),
            layered_cache_registry,
        )
        .with_process_manager(Arc::new(ProcessManager::new(String::new(), None)))
        .build();

        (catalog_manager, TableMetadataManager::new(backend))
    }

    #[tokio::test]
    async fn test_resolve_view() {
        let mut query_ctx = QueryContext::with_channel("greptime", "public", Channel::Postgres);
        query_ctx.set_extension("test_user", "alice");
        let query_ctx = Arc::new(query_ctx);
        let (catalog_manager, table_metadata_manager) = view_catalog();
        let mut view_info = common_meta::key::test_utils::new_test_table_info(1024);
        view_info.table_type = TableType::View;
        let logical_plan = vec![1, 2, 3];
        // Create view metadata
        table_metadata_manager
            .create_view_metadata(
                view_info.clone(),
                logical_plan,
                HashSet::new(),
                vec!["a".to_string(), "b".to_string()],
                vec!["id".to_string(), "name".to_string()],
                "definition".to_string(),
            )
            .await
            .unwrap();

        for (id, name) in [(1025, "dashboard"), (1026, "alert_events")] {
            let mut info = test_create_table_task(name, id).table_info;
            info.schema_name = DEFAULT_PRIVATE_SCHEMA_NAME.into();
            if name == "dashboard" {
                let mut columns = info.meta.schema.column_schemas().to_vec();
                columns[1].name = "name".into();
                info.meta.schema = Arc::new(datatypes::schema::Schema::new(columns));
            }
            table_metadata_manager
                .create_table_metadata(info, TableRouteValue::physical(vec![]), Default::default())
                .await
                .unwrap();
        }

        let provider = |schema, dependency| {
            DfTableSourceProvider::new(
                catalog_manager.clone(),
                true,
                query_ctx.clone(),
                Arc::new(MockDecoder { schema, dependency }),
                true,
            )
        };
        let mut table_provider = provider("pg_catalog", "pg_class");

        // View not found
        let table_ref = TableReference::bare("not_exists_view");
        assert!(table_provider.resolve_table(table_ref).await.is_err());

        let table_ref = TableReference::bare(view_info.name);
        let source = table_provider
            .resolve_table(table_ref.clone())
            .await
            .unwrap();
        assert_eq!(
            r#"
Projection: person.id AS a, person.name AS b
  Filter: person.id > Int32(500)
    TableScan: person"#,
            format!("\n{}", source.get_logical_plan().unwrap())
        );

        catalog_manager.set_metadata_visibility_provider(Arc::new(ViewVisibility));
        for (schema, table) in [
            ("pg_catalog", "pg_class"),
            ("pg_catalog", "pg_type"),
            ("information_schema", "tables"),
            ("information_schema", "build_info"),
            (DEFAULT_PRIVATE_SCHEMA_NAME, "dashboard"),
        ] {
            provider(schema, table)
                .resolve_table(table_ref.clone())
                .await
                .unwrap();
        }
        for (schema, table) in [
            ("pg_catalog", "pg_roles"),
            ("information_schema", "process_list"),
            (DEFAULT_PRIVATE_SCHEMA_NAME, "alert_events"),
        ] {
            let Err(error) = provider(schema, table)
                .resolve_table(table_ref.clone())
                .await
            else {
                panic!("{schema}.{table} should be denied through the view");
            };
            assert_eq!(error.status_code(), StatusCode::AccessDenied, "{error:?}");
        }
    }

    #[tokio::test]
    async fn test_resolve_view_avoids_pg_catalog_fallback_and_reuses_execution_context() {
        use datafusion::datasource::provider_as_source;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use session::context::QueryContextBuilder;

        struct GraphDecoder;

        #[async_trait::async_trait]
        impl SubstraitPlanDecoder for GraphDecoder {
            async fn decode(
                &self,
                _: bytes::Bytes,
                catalog_list: Arc<dyn CatalogProviderList>,
                _: bool,
            ) -> QueryResult<LogicalPlan> {
                let catalog = catalog_list.catalog("greptime").unwrap();
                assert!(
                    catalog
                        .schema("public")
                        .unwrap()
                        .table("pg_namespace")
                        .await
                        .is_err()
                );
                let provider = catalog
                    .schema("greptime_private")
                    .unwrap()
                    .table("semantic_entities")
                    .await
                    .unwrap()
                    .unwrap();
                Ok(LogicalPlanBuilder::scan(
                    "semantic_entities",
                    provider_as_source(provider),
                    None,
                )
                .unwrap()
                .project(vec![col("entity_id")])
                .unwrap()
                .build()
                .unwrap())
            }
        }

        let (manager, metadata) = view_catalog();
        manager.set_entity_graph_provider(Arc::new(
            crate::system_schema::semantic_graph::tests::CallerGraph,
        ));
        let mut view = common_meta::key::test_utils::new_test_table_info(1024);
        view.table_type = TableType::View;
        metadata
            .create_view_metadata(
                view.clone(),
                vec![1, 2, 3],
                HashSet::new(),
                vec!["entity_id".into()],
                vec!["entity_id".into()],
                "definition".into(),
            )
            .await
            .unwrap();

        let ctx = QueryContextBuilder::default()
            .current_catalog("greptime".into())
            .current_schema("public".into())
            .channel(Channel::Postgres)
            .build();
        let mut table_provider =
            DfTableSourceProvider::new(manager, true, Arc::new(ctx), Arc::new(GraphDecoder), true);
        let source = table_provider
            .resolve_table(TableReference::bare(view.name.clone()))
            .await
            .unwrap();
        let plan = LogicalPlanBuilder::scan(view.name, source, None)
            .unwrap()
            .build()
            .unwrap();
        for reader in ["reader_a", "reader_b"] {
            let mut config = SessionConfig::new();
            config.set_extension(Arc::new(QueryContext::with("greptime", reader)));
            let batches = SessionContext::new_with_config(config)
                .execute_logical_plan(plan.clone())
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                datatypes::arrow_array::string_array_value_at_index(batches[0].column(0), 0)
                    .unwrap(),
                reader
            );
        }
    }
}
