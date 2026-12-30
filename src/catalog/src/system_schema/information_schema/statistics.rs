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

use std::sync::{Arc, Weak};

use arrow_schema::SchemaRef as ArrowSchemaRef;
pub use catalog_api::information_schema::statistics::{
    CARDINALITY, COLLATION, COLUMN_NAME, COMMENT, EXPRESSION, GREPTIME_INDEX_TYPE, INDEX_COMMENT,
    INDEX_NAME, INDEX_SCHEMA, INDEX_TYPE, IS_VISIBLE, NON_UNIQUE, NULLABLE, PACKED, SEQ_IN_INDEX,
    SUB_PART, TABLE_CATALOG, TABLE_NAME, TABLE_SCHEMA,
};
use common_catalog::consts::{INFORMATION_SCHEMA_NAME, INFORMATION_SCHEMA_STATISTICS_TABLE_ID};
use common_error::ext::BoxedError;
use common_recordbatch::adapter::RecordBatchStreamAdapter;
use common_recordbatch::{RecordBatch, SendableRecordBatchStream};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::SendableRecordBatchStream as DfSendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter as DfRecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream as DfPartitionStream;
use datatypes::prelude::{ConcreteDataType, ScalarVectorBuilder, VectorRef};
use datatypes::schema::{ColumnSchema, FulltextBackend, Schema, SchemaRef};
use datatypes::value::Value;
use datatypes::vectors::{Int64VectorBuilder, StringVectorBuilder};
use futures::TryStreamExt;
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt};
use store_api::sst_entry::{
    PUFFIN_INDEX_TYPE_BLOOM_FILTER, PUFFIN_INDEX_TYPE_FULLTEXT_BLOOM,
    PUFFIN_INDEX_TYPE_FULLTEXT_INVERTED, PUFFIN_INDEX_TYPE_INVERTED,
};
#[cfg(feature = "enterprise")]
use store_api::sst_entry::{PUFFIN_INDEX_TYPE_HLL, PUFFIN_INDEX_TYPE_KLL, PUFFIN_INDEX_TYPE_MG};
use store_api::storage::{ScanRequest, TableId};

use crate::CatalogManager;
use crate::error::{
    CreateRecordBatchSnafu, InternalSnafu, Result, UpgradeWeakCatalogManagerRefSnafu,
};
use crate::system_schema::SystemTable;
use crate::system_schema::information_schema::key_column_usage::{
    CONSTRAINT_NAME_FULLTEXT_INDEX, CONSTRAINT_NAME_INVERTED_INDEX, CONSTRAINT_NAME_PRI,
    CONSTRAINT_NAME_SKIPPING_INDEX, CONSTRAINT_NAME_TIME_INDEX,
};
#[cfg(feature = "enterprise")]
use crate::system_schema::information_schema::key_column_usage::{
    CONSTRAINT_NAME_HLL_INDEX, CONSTRAINT_NAME_KLL_INDEX, CONSTRAINT_NAME_MG_INDEX,
};
use crate::system_schema::information_schema::{
    InformationSchemaTableScope, InformationTable, Predicates, STATISTICS,
    primary_key_encoding_index_type,
};
use crate::system_schema::visibility::{MetadataObject, RowVisibility};

const INIT_CAPACITY: usize = 42;
const MYSQL_DEFAULT_CATALOG: &str = "def";
const ASCENDING_COLLATION: &str = "A";
const YES: &str = "YES";
const EMPTY: &str = "";
const PRIMARY: &str = "PRIMARY";
const TIME: &str = "TIME";
const FULLTEXT: &str = "FULLTEXT";
const INVERTED: &str = "INVERTED";
const SKIPPING: &str = "SKIPPING";
#[cfg(feature = "enterprise")]
const HLL: &str = "HLL";
#[cfg(feature = "enterprise")]
const KLL: &str = "KLL";
#[cfg(feature = "enterprise")]
const MG: &str = "MG";
const JSON_PATH: &str = "JSON_PATH";
const CONSTRAINT_NAME_PATH_INDEX: &str = "PATHS INDEX";
const SECONDARY_INDEX_SEQ: i64 = 1;

/// The `information_schema.statistics` table provides index metadata in a
/// MySQL-compatible shape.
#[derive(Debug)]
pub(super) struct InformationSchemaStatistics {
    schema: SchemaRef,
    catalog_name: String,
    catalog_manager: Weak<dyn CatalogManager>,
    query_ctx: Option<QueryContextRef>,
}

impl InformationSchemaStatistics {
    pub(super) fn with_query_ctx(
        catalog_name: String,
        catalog_manager: Weak<dyn CatalogManager>,
        query_ctx: Option<QueryContextRef>,
    ) -> Self {
        Self {
            schema: Self::schema(),
            catalog_name,
            catalog_manager,
            query_ctx,
        }
    }

    pub(crate) fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            ColumnSchema::new(TABLE_CATALOG, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(TABLE_SCHEMA, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(TABLE_NAME, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(NON_UNIQUE, ConcreteDataType::int64_datatype(), false),
            ColumnSchema::new(INDEX_SCHEMA, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(INDEX_NAME, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(SEQ_IN_INDEX, ConcreteDataType::int64_datatype(), false),
            ColumnSchema::new(COLUMN_NAME, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(COLLATION, ConcreteDataType::string_datatype(), true),
            ColumnSchema::new(CARDINALITY, ConcreteDataType::int64_datatype(), true),
            ColumnSchema::new(SUB_PART, ConcreteDataType::int64_datatype(), true),
            ColumnSchema::new(PACKED, ConcreteDataType::string_datatype(), true),
            ColumnSchema::new(NULLABLE, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(INDEX_TYPE, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(COMMENT, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(INDEX_COMMENT, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(IS_VISIBLE, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(EXPRESSION, ConcreteDataType::string_datatype(), true),
            ColumnSchema::new(
                GREPTIME_INDEX_TYPE,
                ConcreteDataType::string_datatype(),
                true,
            ),
        ]))
    }

    fn builder(&self) -> InformationSchemaStatisticsBuilder {
        InformationSchemaStatisticsBuilder::new(
            self.schema.clone(),
            self.catalog_name.clone(),
            self.catalog_manager.clone(),
            self.query_ctx.clone(),
        )
    }
}

impl InformationTable for InformationSchemaStatistics {
    fn scope(&self) -> InformationSchemaTableScope {
        InformationSchemaTableScope::Catalog
    }
}

impl SystemTable for InformationSchemaStatistics {
    fn table_id(&self) -> TableId {
        INFORMATION_SCHEMA_STATISTICS_TABLE_ID
    }

    fn table_name(&self) -> &'static str {
        STATISTICS
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn to_stream(&self, request: ScanRequest) -> Result<SendableRecordBatchStream> {
        let schema = self.schema.arrow_schema().clone();
        let mut builder = self.builder();
        let stream = Box::pin(DfRecordBatchStreamAdapter::new(
            schema,
            futures::stream::once(async move {
                builder
                    .make_statistics(Some(request))
                    .await
                    .map(|x| x.into_df_record_batch())
                    .map_err(Into::into)
            }),
        ));
        Ok(Box::pin(
            RecordBatchStreamAdapter::try_new(stream)
                .map_err(BoxedError::new)
                .context(InternalSnafu)?,
        ))
    }
}

struct InformationSchemaStatisticsBuilder {
    schema: SchemaRef,
    catalog_name: String,
    catalog_manager: Weak<dyn CatalogManager>,
    query_ctx: Option<QueryContextRef>,

    table_catalogs: StringVectorBuilder,
    table_schemas: StringVectorBuilder,
    table_names: StringVectorBuilder,
    non_unique: Int64VectorBuilder,
    index_schemas: StringVectorBuilder,
    index_names: StringVectorBuilder,
    seq_in_index: Int64VectorBuilder,
    column_names: StringVectorBuilder,
    collations: StringVectorBuilder,
    cardinalities: Int64VectorBuilder,
    sub_parts: Int64VectorBuilder,
    packed: StringVectorBuilder,
    nullable: StringVectorBuilder,
    index_types: StringVectorBuilder,
    comments: StringVectorBuilder,
    index_comments: StringVectorBuilder,
    is_visible: StringVectorBuilder,
    expressions: StringVectorBuilder,
    greptime_index_types: StringVectorBuilder,
}

impl InformationSchemaStatisticsBuilder {
    fn new(
        schema: SchemaRef,
        catalog_name: String,
        catalog_manager: Weak<dyn CatalogManager>,
        query_ctx: Option<QueryContextRef>,
    ) -> Self {
        Self {
            schema,
            catalog_name,
            catalog_manager,
            query_ctx,
            table_catalogs: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            table_schemas: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            table_names: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            non_unique: Int64VectorBuilder::with_capacity(INIT_CAPACITY),
            index_schemas: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            index_names: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            seq_in_index: Int64VectorBuilder::with_capacity(INIT_CAPACITY),
            column_names: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            collations: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            cardinalities: Int64VectorBuilder::with_capacity(INIT_CAPACITY),
            sub_parts: Int64VectorBuilder::with_capacity(INIT_CAPACITY),
            packed: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            nullable: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            index_types: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            comments: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            index_comments: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            is_visible: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            expressions: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            greptime_index_types: StringVectorBuilder::with_capacity(INIT_CAPACITY),
        }
    }

    async fn make_statistics(&mut self, request: Option<ScanRequest>) -> Result<RecordBatch> {
        let catalog_name = self.catalog_name.clone();
        let catalog_manager = self
            .catalog_manager
            .upgrade()
            .context(UpgradeWeakCatalogManagerRefSnafu)?;
        let visibility = RowVisibility::for_scan(
            catalog_manager.as_ref(),
            self.query_ctx.as_ref(),
            &catalog_name,
            INFORMATION_SCHEMA_NAME,
        )?;
        let predicates = Predicates::from_scan_request(&request);

        for schema_name in catalog_manager.schema_names(&catalog_name, None).await? {
            let mut stream = catalog_manager.tables(&catalog_name, &schema_name, None);

            while let Some(table) = stream.try_next().await? {
                let table_info = table.table_info();
                if !visibility.is_visible(MetadataObject::table(
                    &catalog_name,
                    &schema_name,
                    &table_info,
                ))? {
                    continue;
                }
                let table_name = &table_info.name;
                let keys = &table_info.meta.primary_key_indices;
                let schema = table.schema();
                let primary_key_encoding =
                    primary_key_encoding_index_type(&table_info.meta.options.extra_options);

                for (primary_key_seq, idx) in keys.iter().enumerate() {
                    if let Some(column) = schema.column_schemas().get(*idx) {
                        self.add_statistics(
                            &predicates,
                            &schema_name,
                            table_name,
                            0,
                            CONSTRAINT_NAME_PRI,
                            primary_key_seq as i64 + 1,
                            column,
                            PRIMARY,
                            primary_key_encoding,
                        );
                    }
                }

                for column in schema.column_schemas() {
                    if column.is_time_index() {
                        self.add_statistics(
                            &predicates,
                            &schema_name,
                            table_name,
                            1,
                            CONSTRAINT_NAME_TIME_INDEX,
                            1,
                            column,
                            TIME,
                            EMPTY,
                        );
                    }
                    if column.is_inverted_indexed() {
                        let index_name =
                            column_index_name(CONSTRAINT_NAME_INVERTED_INDEX, &column.name);
                        self.add_statistics(
                            &predicates,
                            &schema_name,
                            table_name,
                            1,
                            &index_name,
                            SECONDARY_INDEX_SEQ,
                            column,
                            INVERTED,
                            PUFFIN_INDEX_TYPE_INVERTED,
                        );
                    }
                    if let Ok(Some(options)) = column.fulltext_options()
                        && options.enable
                    {
                        let greptime_index_type = match options.backend {
                            FulltextBackend::Bloom => PUFFIN_INDEX_TYPE_FULLTEXT_BLOOM,
                            FulltextBackend::Tantivy => PUFFIN_INDEX_TYPE_FULLTEXT_INVERTED,
                        };
                        let index_name =
                            column_index_name(CONSTRAINT_NAME_FULLTEXT_INDEX, &column.name);
                        self.add_statistics(
                            &predicates,
                            &schema_name,
                            table_name,
                            1,
                            &index_name,
                            SECONDARY_INDEX_SEQ,
                            column,
                            FULLTEXT,
                            greptime_index_type,
                        );
                    }
                    if column.is_skipping_indexed() {
                        let index_name =
                            column_index_name(CONSTRAINT_NAME_SKIPPING_INDEX, &column.name);
                        self.add_statistics(
                            &predicates,
                            &schema_name,
                            table_name,
                            1,
                            &index_name,
                            SECONDARY_INDEX_SEQ,
                            column,
                            SKIPPING,
                            PUFFIN_INDEX_TYPE_BLOOM_FILTER,
                        );
                    }
                    #[cfg(feature = "enterprise")]
                    for (enabled, name, index_type, greptime_index_type) in [
                        (
                            matches!(column.hll_options(), Ok(Some(_))),
                            CONSTRAINT_NAME_HLL_INDEX,
                            HLL,
                            PUFFIN_INDEX_TYPE_HLL,
                        ),
                        (
                            matches!(column.kll_options(), Ok(Some(_))),
                            CONSTRAINT_NAME_KLL_INDEX,
                            KLL,
                            PUFFIN_INDEX_TYPE_KLL,
                        ),
                        (
                            matches!(column.mg_options(), Ok(Some(_))),
                            CONSTRAINT_NAME_MG_INDEX,
                            MG,
                            PUFFIN_INDEX_TYPE_MG,
                        ),
                    ] {
                        if enabled {
                            let index_name = column_index_name(name, &column.name);
                            self.add_statistics(
                                &predicates,
                                &schema_name,
                                table_name,
                                1,
                                &index_name,
                                SECONDARY_INDEX_SEQ,
                                column,
                                index_type,
                                greptime_index_type,
                            );
                        }
                    }
                    if let Ok(Some(_)) = column.path_index_options() {
                        let index_name =
                            column_index_name(CONSTRAINT_NAME_PATH_INDEX, &column.name);
                        self.add_statistics(
                            &predicates,
                            &schema_name,
                            table_name,
                            1,
                            &index_name,
                            SECONDARY_INDEX_SEQ,
                            column,
                            JSON_PATH,
                            JSON_PATH,
                        );
                    }
                }
            }
        }

        self.finish()
    }

    #[allow(clippy::too_many_arguments)]
    fn add_statistics(
        &mut self,
        predicates: &Predicates,
        table_schema: &str,
        table_name: &str,
        non_unique: i64,
        index_name: &str,
        seq_in_index: i64,
        column: &ColumnSchema,
        index_type: &str,
        greptime_index_type: &str,
    ) {
        // MySQL's `information_schema.statistics.nullable` is `YES` or `''`,
        // unlike `columns.is_nullable` which is `YES`/`NO`.
        let nullable = if column.is_nullable() { YES } else { EMPTY };
        let row = [
            (TABLE_CATALOG, &Value::from(MYSQL_DEFAULT_CATALOG)),
            (TABLE_SCHEMA, &Value::from(table_schema)),
            (TABLE_NAME, &Value::from(table_name)),
            (NON_UNIQUE, &Value::from(non_unique)),
            (INDEX_SCHEMA, &Value::from(table_schema)),
            (INDEX_NAME, &Value::from(index_name)),
            (SEQ_IN_INDEX, &Value::from(seq_in_index)),
            (COLUMN_NAME, &Value::from(column.name.as_str())),
            (NULLABLE, &Value::from(nullable)),
            (INDEX_TYPE, &Value::from(index_type)),
            (GREPTIME_INDEX_TYPE, &Value::from(greptime_index_type)),
        ];

        if !predicates.eval(&row) {
            return;
        }

        self.table_catalogs.push(Some(MYSQL_DEFAULT_CATALOG));
        self.table_schemas.push(Some(table_schema));
        self.table_names.push(Some(table_name));
        self.non_unique.push(Some(non_unique));
        self.index_schemas.push(Some(table_schema));
        self.index_names.push(Some(index_name));
        self.seq_in_index.push(Some(seq_in_index));
        self.column_names.push(Some(&column.name));
        self.collations.push(Some(ASCENDING_COLLATION));
        self.cardinalities.push(None);
        self.sub_parts.push(None);
        self.packed.push(None);
        self.nullable.push(Some(nullable));
        self.index_types.push(Some(index_type));
        self.comments.push(Some(EMPTY));
        self.index_comments.push(Some(EMPTY));
        self.is_visible.push(Some(YES));
        self.expressions.push(None);
        self.greptime_index_types.push(Some(greptime_index_type));
    }

    fn finish(&mut self) -> Result<RecordBatch> {
        let columns: Vec<VectorRef> = vec![
            Arc::new(self.table_catalogs.finish()),
            Arc::new(self.table_schemas.finish()),
            Arc::new(self.table_names.finish()),
            Arc::new(self.non_unique.finish()),
            Arc::new(self.index_schemas.finish()),
            Arc::new(self.index_names.finish()),
            Arc::new(self.seq_in_index.finish()),
            Arc::new(self.column_names.finish()),
            Arc::new(self.collations.finish()),
            Arc::new(self.cardinalities.finish()),
            Arc::new(self.sub_parts.finish()),
            Arc::new(self.packed.finish()),
            Arc::new(self.nullable.finish()),
            Arc::new(self.index_types.finish()),
            Arc::new(self.comments.finish()),
            Arc::new(self.index_comments.finish()),
            Arc::new(self.is_visible.finish()),
            Arc::new(self.expressions.finish()),
            Arc::new(self.greptime_index_types.finish()),
        ];
        RecordBatch::new(self.schema.clone(), columns).context(CreateRecordBatchSnafu)
    }
}

fn column_index_name(index_name: &str, column_name: &str) -> String {
    format!("{}_{}", index_name.replace(' ', "_"), column_name)
}

impl DfPartitionStream for InformationSchemaStatistics {
    fn schema(&self) -> &ArrowSchemaRef {
        self.schema.arrow_schema()
    }

    fn execute(&self, _: Arc<TaskContext>) -> DfSendableRecordBatchStream {
        let schema = self.schema.arrow_schema().clone();
        let mut builder = self.builder();
        Box::pin(DfRecordBatchStreamAdapter::new(
            schema,
            futures::stream::once(async move {
                builder
                    .make_statistics(None)
                    .await
                    .map(|x| x.into_df_record_batch())
                    .map_err(Into::into)
            }),
        ))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::AsArray;
    use common_catalog::consts::DEFAULT_CATALOG_NAME;
    use datafusion::prelude::{col, lit};
    #[cfg(feature = "enterprise")]
    use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;
    use table::test_util::MemTable;

    use super::*;
    use crate::memory::MemoryCatalogManager;

    #[tokio::test]
    async fn test_json_paths_statistics_hides_backend() {
        use datatypes::schema::SkippingIndexOptions;
        use datatypes::types::json_type::JsonNativeType;

        let paths = ColumnSchema::new(
            "payload",
            ConcreteDataType::json2(JsonNativeType::object()),
            true,
        )
        .with_path_index_options(SkippingIndexOptions::default())
        .unwrap();
        let skipping = ColumnSchema::new("plain", ConcreteDataType::string_datatype(), true)
            .with_skipping_options(SkippingIndexOptions::default())
            .unwrap();
        let inverted = ColumnSchema::new("tag", ConcreteDataType::string_datatype(), true)
            .with_inverted_index(true);
        let schema = Arc::new(Schema::new(vec![paths, skipping, inverted]));
        let table = MemTable::table("logs", RecordBatch::new_empty(schema));
        let manager: Arc<dyn CatalogManager> = MemoryCatalogManager::new_with_table(table);
        let statistics = InformationSchemaStatistics::with_query_ctx(
            DEFAULT_CATALOG_NAME.to_string(),
            Arc::downgrade(&manager),
            None,
        );
        for (filter, expected) in [
            (
                col(TABLE_NAME).eq(lit("logs")),
                vec![
                    ["payload", "PATHS_INDEX_payload", "JSON_PATH", "JSON_PATH"],
                    [
                        "plain",
                        "SKIPPING_INDEX_plain",
                        "SKIPPING",
                        PUFFIN_INDEX_TYPE_BLOOM_FILTER,
                    ],
                    [
                        "tag",
                        "INVERTED_INDEX_tag",
                        "INVERTED",
                        PUFFIN_INDEX_TYPE_INVERTED,
                    ],
                ],
            ),
            (
                col(GREPTIME_INDEX_TYPE).eq(lit("JSON_PATH")),
                vec![["payload", "PATHS_INDEX_payload", "JSON_PATH", "JSON_PATH"]],
            ),
        ] {
            let batch = statistics
                .builder()
                .make_statistics(Some(ScanRequest {
                    filters: vec![filter],
                    ..Default::default()
                }))
                .await
                .unwrap();
            let strings = |name| batch.column_by_name(name).unwrap().as_string::<i32>();
            let rows = (0..batch.num_rows())
                .map(|i| {
                    [COLUMN_NAME, INDEX_NAME, INDEX_TYPE, GREPTIME_INDEX_TYPE]
                        .map(|name| strings(name).value(i))
                })
                .collect::<Vec<_>>();
            assert_eq!(rows, expected);
        }
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_sketch_index_statistics() {
        let value = ColumnSchema::new("val", ConcreteDataType::uint64_datatype(), false)
            .with_hll_options(Default::default())
            .unwrap()
            .with_kll_options(Default::default())
            .unwrap()
            .with_mg_options(Default::default())
            .unwrap();
        let tsid = ColumnSchema::new(
            DATA_SCHEMA_TSID_COLUMN_NAME,
            ConcreteDataType::uint64_datatype(),
            false,
        )
        .with_kll_options(Default::default())
        .unwrap();
        let plain = ColumnSchema::new("plain", ConcreteDataType::uint64_datatype(), false);
        let schema = Arc::new(Schema::new(vec![value, tsid, plain]));
        let table = MemTable::table("metrics", RecordBatch::new_empty(schema));
        let manager: Arc<dyn CatalogManager> = MemoryCatalogManager::new_with_table(table);
        let statistics = InformationSchemaStatistics::with_query_ctx(
            DEFAULT_CATALOG_NAME.to_string(),
            Arc::downgrade(&manager),
            None,
        );

        let val_hll = ["val", "HLL_INDEX_val", "HLL", "hll"];
        let val_kll = ["val", "KLL_INDEX_val", "KLL", "kll"];
        let val_mg = ["val", "MG_INDEX_val", "MG", "mg"];
        let tsid_kll = ["__tsid", "KLL_INDEX___tsid", "KLL", "kll"];
        for (filter, expected) in [
            (
                col(TABLE_NAME).eq(lit("metrics")),
                vec![val_hll, val_kll, val_mg, tsid_kll],
            ),
            (
                col(GREPTIME_INDEX_TYPE).eq(lit("kll")),
                vec![val_kll, tsid_kll],
            ),
        ] {
            let batch = statistics
                .builder()
                .make_statistics(Some(ScanRequest {
                    filters: vec![filter],
                    ..Default::default()
                }))
                .await
                .unwrap();
            let strings = |name| batch.column_by_name(name).unwrap().as_string::<i32>();
            let rows = (0..batch.num_rows())
                .map(|i| {
                    [COLUMN_NAME, INDEX_NAME, INDEX_TYPE, GREPTIME_INDEX_TYPE]
                        .map(|name| strings(name).value(i))
                })
                .collect::<Vec<_>>();
            assert_eq!(rows, expected);
        }
    }
}
