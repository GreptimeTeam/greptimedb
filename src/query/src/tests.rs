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

use catalog::memory::MemoryCatalogManager;
use common_query::OutputData;
use common_recordbatch::{RecordBatch, util};
use session::context::QueryContext;
use table::TableRef;

use crate::options::QueryOptions;
use crate::parser::QueryLanguageParser;
use crate::{QueryEngineFactory, QueryEngineRef};

mod query_engine_test;
mod time_range_filter_test;

mod function;
mod vec_avg_test;
mod vec_product_test;
mod vec_sum_test;

async fn exec_selection(engine: QueryEngineRef, sql: &str) -> Vec<RecordBatch> {
    let query_ctx = QueryContext::arc();
    let stmt = QueryLanguageParser::parse_sql(sql, &query_ctx).unwrap();
    let plan = engine
        .planner()
        .plan(&stmt, query_ctx.clone())
        .await
        .unwrap();
    let OutputData::Stream(stream) = engine.execute(plan, query_ctx).await.unwrap().data else {
        unreachable!()
    };
    util::collect(stream).await.unwrap()
}

pub fn new_query_engine_with_table(table: TableRef) -> QueryEngineRef {
    let catalog_manager = MemoryCatalogManager::new_with_table(table);

    QueryEngineFactory::new(
        catalog_manager,
        None,
        None,
        None,
        None,
        false,
        QueryOptions::default(),
    )
    .query_engine()
}

/// InfluxDB ingestion stores the measurement and field names it receives
/// verbatim, so a table written as `Датчик.Значение` is only reachable when
/// planning folds ASCII alone and lets the non-ASCII letters through.
#[tokio::test]
async fn test_select_resolves_an_ingested_non_ascii_table_and_column() {
    use std::sync::Arc;

    use arrow::array::{Array, StringArray};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{StringVector, VectorRef};
    use table::test_util::MemTable;

    let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
        "Значение",
        ConcreteDataType::string_datatype(),
        false,
    )]));
    let columns: Vec<VectorRef> = vec![Arc::new(StringVector::from_slice(&["found"]))];
    let recordbatch = RecordBatch::new(schema, columns).unwrap();
    let engine = new_query_engine_with_table(MemTable::table("Датчик", recordbatch));

    let batches = exec_selection(engine, "SELECT Значение FROM Датчик").await;

    assert_eq!(1, batches.len());
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("the field is a string array");
    assert_eq!(1, values.len());
    assert_eq!("found", values.value(0));
}
