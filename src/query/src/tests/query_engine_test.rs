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

use std::sync::Arc;

use arrow::array::{ArrayRef, UInt32Array};
use catalog::RegisterTableRequest;
use catalog::memory::MemoryCatalogManager;
use common_base::Plugins;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, NUMBERS_TABLE_ID};
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_query::OutputData;
use common_recordbatch::{RecordBatch, util};
use datafusion::datasource::DefaultTableSource;
use datafusion_expr::logical_plan::builder::LogicalPlanBuilder;
use datatypes::prelude::*;
use datatypes::schema::{ColumnSchema, Schema};
use datatypes::vectors::UInt32Vector;
use session::context::QueryContext;
use snafu::ResultExt;
use table::table::adapter::DfTableProviderAdapter;
use table::table::numbers::{NUMBERS_TABLE_NAME, NumbersTable};
use table::test_util::MemTable;

use crate::error::{QueryExecutionSnafu, Result};
use crate::options::QueryOptions as QueryOptionsNew;
use crate::parser::QueryLanguageParser;
use crate::query_engine::QueryEngineFactory;
use crate::query_engine::options::QueryOptions;

#[tokio::test]
async fn test_datafusion_query_engine() -> Result<()> {
    common_telemetry::init_default_ut_logging();
    let catalog_list = catalog::memory::new_memory_catalog_manager()
        .map_err(BoxedError::new)
        .context(QueryExecutionSnafu)?;
    let factory = QueryEngineFactory::new(
        catalog_list,
        None,
        None,
        None,
        None,
        false,
        QueryOptionsNew::default(),
    );
    let engine = factory.query_engine();

    let column_schemas = vec![ColumnSchema::new(
        "number",
        ConcreteDataType::uint32_datatype(),
        false,
    )];
    let schema = Arc::new(Schema::new(column_schemas));
    let columns: Vec<VectorRef> = vec![Arc::new(UInt32Vector::from_slice(
        (0..100).collect::<Vec<_>>(),
    ))];
    let recordbatch = RecordBatch::new(schema, columns).unwrap();
    let table = MemTable::table("numbers", recordbatch);

    let limit = 10;
    let table_provider = Arc::new(DfTableProviderAdapter::new(table.clone()));
    let plan = LogicalPlanBuilder::scan(
        "numbers",
        Arc::new(DefaultTableSource { table_provider }),
        None,
    )
    .unwrap()
    .limit(0, Some(limit))
    .unwrap()
    .build()
    .unwrap();

    let output = engine.execute(plan, QueryContext::arc()).await?;

    let recordbatch = match output.data {
        OutputData::Stream(recordbatch) => recordbatch,
        _ => unreachable!(),
    };

    let numbers = util::collect(recordbatch).await.unwrap();

    assert_eq!(1, numbers.len());
    assert_eq!(numbers[0].num_columns(), 1);
    assert_eq!(1, numbers[0].schema.num_columns());
    assert_eq!("number", numbers[0].schema.column_schemas()[0].name);

    let batch = &numbers[0];
    assert_eq!(1, batch.num_columns());
    assert_eq!(batch.column(0).len(), limit);
    let expected = Arc::new(UInt32Array::from_iter_values(
        (0u32..limit as u32).collect::<Vec<_>>(),
    )) as ArrayRef;
    assert_eq!(batch.column(0), &expected);

    Ok(())
}

fn catalog_manager() -> Result<Arc<MemoryCatalogManager>> {
    let catalog_manager = catalog::memory::new_memory_catalog_manager().unwrap();
    let req = RegisterTableRequest {
        catalog: DEFAULT_CATALOG_NAME.to_string(),
        schema: DEFAULT_SCHEMA_NAME.to_string(),
        table_name: NUMBERS_TABLE_NAME.to_string(),
        table_id: NUMBERS_TABLE_ID,
        table: NumbersTable::table(NUMBERS_TABLE_ID),
    };
    let _ = catalog_manager.register_table_sync(req).unwrap();

    Ok(catalog_manager)
}

#[tokio::test]
async fn test_query_validate() -> Result<()> {
    common_telemetry::init_default_ut_logging();
    let catalog_list = catalog_manager()?;

    // set plugins
    let plugins = Plugins::new();
    plugins.insert(QueryOptions {
        disallow_cross_catalog_query: true,
    });

    let factory = QueryEngineFactory::try_new_with_plugins(
        catalog_list,
        None,
        None,
        None,
        None,
        None,
        false,
        plugins,
        QueryOptionsNew::default(),
    )
    .unwrap();
    let engine = factory.query_engine();

    let stmt =
        QueryLanguageParser::parse_sql("select number from public.numbers", &QueryContext::arc())
            .unwrap();
    assert!(
        engine
            .planner()
            .plan(&stmt, QueryContext::arc())
            .await
            .is_ok()
    );

    let stmt = QueryLanguageParser::parse_sql(
        "select number from other_catalog.public.numbers",
        &QueryContext::arc(),
    )
    .unwrap();
    let err = engine
        .planner()
        .plan(&stmt, QueryContext::arc())
        .await
        .unwrap_err();
    assert_eq!(StatusCode::AccessDenied, err.status_code(), "{err:?}");
    Ok(())
}

/// An unrelated catalog view cannot be decoded; resolving it as a table must fail.
async fn catalog_with_broken_view(name: &str) -> catalog::CatalogManagerRef {
    use cache::{build_fundamental_cache_registry, with_default_composite_cache_registry};
    use catalog::information_schema::NoopInformationExtension;
    use catalog::kvbackend::KvBackendCatalogManagerBuilder;
    use common_meta::cache::LayeredCacheRegistryBuilder;
    use common_meta::key::TableMetadataManager;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use table::metadata::TableType;
    use table::test_util::table_info::test_table_info;

    let backend = Arc::new(MemoryKvBackend::default());
    let caches = LayeredCacheRegistryBuilder::default()
        .add_cache_registry(build_fundamental_cache_registry(backend.clone()));
    let caches = with_default_composite_cache_registry(caches)
        .unwrap()
        .build();
    let mut info = test_table_info(
        1024,
        name,
        DEFAULT_SCHEMA_NAME,
        DEFAULT_CATALOG_NAME,
        NumbersTable::table(NUMBERS_TABLE_ID).schema(),
    );
    info.table_type = TableType::View;
    TableMetadataManager::new(backend.clone())
        .create_view_metadata(
            info,
            vec![0xff],
            Default::default(),
            vec![],
            vec![],
            "SELECT 1".to_string(),
        )
        .await
        .unwrap();
    KvBackendCatalogManagerBuilder::new(
        Arc::new(NoopInformationExtension),
        backend,
        Arc::new(caches),
    )
    .build()
}

#[tokio::test]
async fn test_catalog_table_function_binding() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::Int64Array;
    use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
    use common_recordbatch::{DfRecordBatch, DfSendableRecordBatchStream};
    use datafusion::catalog::TableProvider;
    use datafusion::catalog::streaming::StreamingTable;
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::PartitionStream;
    use datafusion_common::{Result as DfResult, ScalarValue};
    use session::context::QueryContextRef;

    use crate::query_engine::{TableFunctionArg, TableFunctionBinder, TableFunctionBinderRef};
    use crate::tests::exec_selection;

    #[derive(Debug)]
    struct ProbePartition {
        schema: SchemaRef,
        value: i64,
        reads: Arc<AtomicUsize>,
    }

    impl PartitionStream for ProbePartition {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _: Arc<TaskContext>) -> DfSendableRecordBatchStream {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let array = Arc::new(Int64Array::from(vec![self.value]));
            let batch = DfRecordBatch::try_new(self.schema.clone(), vec![array]).unwrap();
            Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                futures::stream::iter([Ok(batch)]),
            ))
        }
    }

    struct ProbeBinder {
        reads: Arc<AtomicUsize>,
        binds: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl TableFunctionBinder for ProbeBinder {
        fn supports(&self, name: &str) -> bool {
            name == "catalog_probe"
        }

        async fn bind(
            &self,
            _: &str,
            args: Vec<TableFunctionArg>,
            _: QueryContextRef,
        ) -> DfResult<Arc<dyn TableProvider>> {
            self.binds.fetch_add(1, Ordering::Relaxed);
            let [
                TableFunctionArg {
                    name: None,
                    value: ScalarValue::Utf8(Some(column)),
                },
                TableFunctionArg {
                    name: Some(option),
                    value: ScalarValue::Int64(Some(value)),
                },
            ] = args.as_slice()
            else {
                return datafusion_common::plan_err!(
                    "probe expects a column name and a named BIGINT"
                );
            };
            assert_eq!(option, "value");
            let schema = Arc::new(ArrowSchema::new(vec![Field::new(
                column,
                DataType::Int64,
                false,
            )]));
            let partition = ProbePartition {
                schema: schema.clone(),
                value: *value,
                reads: self.reads.clone(),
            };
            Ok(Arc::new(StreamingTable::try_new(
                schema,
                vec![Arc::new(partition)],
            )?))
        }
    }

    sql::util::register_table_literal_functions(&["catalog_probe"]);
    let reads = Arc::new(AtomicUsize::new(0));
    let binds = Arc::new(AtomicUsize::new(0));
    let plugins = Plugins::new();
    plugins.insert::<TableFunctionBinderRef>(Arc::new(ProbeBinder {
        reads: reads.clone(),
        binds: binds.clone(),
    }));
    let engine = QueryEngineFactory::new_with_plugins(
        catalog_with_broken_view("catalog_probe").await,
        None,
        None,
        None,
        None,
        None,
        false,
        plugins,
        QueryOptionsNew::default(),
    )
    .query_engine();
    let sql = "SELECT a.x + b.y AS result FROM catalog_probe('x', value => CAST(7 AS BIGINT)) AS a \
               CROSS JOIN catalog_probe('y', value => CAST(9 AS BIGINT)) AS b";
    exec_selection(engine.clone(), &format!("EXPLAIN {sql}")).await;
    assert_eq!(
        reads.load(Ordering::Relaxed),
        0,
        "EXPLAIN must not open a partition"
    );
    let batches = exec_selection(engine.clone(), sql).await;
    let expected: ArrayRef = Arc::new(Int64Array::from(vec![16]));
    assert_eq!(batches[0].column(0), &expected);
    assert_eq!(reads.load(Ordering::Relaxed), 2);

    let repeated = "SELECT a.x + b.x FROM catalog_probe('x', value => CAST(1 AS BIGINT)) AS a \
                    CROSS JOIN catalog_probe('x', value => CAST(1 AS BIGINT)) AS b";
    for _ in 0..2 {
        let before = (binds.load(Ordering::Relaxed), reads.load(Ordering::Relaxed));
        let result = exec_selection(engine.clone(), repeated).await;
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![2]));
        assert_eq!(result[0].column(0), &expected);
        assert_eq!(binds.load(Ordering::Relaxed), before.0 + 1);
        assert_eq!(reads.load(Ordering::Relaxed), before.1 + 2);
    }

    // Calling the function above ignored the broken view. The bare name in the
    // same FROM clause still denotes that view and must report its decode error.
    let ctx = QueryContext::arc();
    let stmt = QueryLanguageParser::parse_sql(
        "SELECT * FROM catalog_probe('x', value => CAST(1 AS BIGINT)) a CROSS JOIN catalog_probe b",
        &ctx,
    )
    .unwrap();
    let err = engine.planner().plan(&stmt, ctx).await.unwrap_err();
    assert!(
        format!("{err:?}").contains("Failed to decode logical plan for view: catalog_probe"),
        "{err:?}"
    );

    for (sql, message) in [
        (
            "SELECT * FROM catalog_probe('x', value => CAST(1 AS BIGINT)) WITH ORDINALITY",
            "WITH ORDINALITY",
        ),
        (
            "SELECT * FROM catalog_probe(concat('x', 'y'), value => 1)",
            "single-quoted table name",
        ),
        (
            "EXPLAIN SELECT * FROM catalog_probe('x', value => (SELECT number FROM numbers))",
            "must be literals",
        ),
        (
            "SELECT * FROM catalog_probe('x', value => abs(-1))",
            "must be literals",
        ),
    ] {
        let ctx = QueryContext::arc();
        let stmt = QueryLanguageParser::parse_sql(sql, &ctx).unwrap();
        let err = engine.planner().plan(&stmt, ctx).await.unwrap_err();
        assert!(err.to_string().contains(message), "{sql}: {err}");
    }
}
