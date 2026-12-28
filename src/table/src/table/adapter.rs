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

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use common_catalog::consts::{METRIC_ENGINE, MITO_ENGINE, MITO2_ENGINE};
use common_query::stream::{StreamFactoryRef, StreamScanAdapter};
use common_recordbatch::OrderOption;
use datafusion_catalog::Session;
use datafusion_catalog::TableProvider;
use datafusion_common::Result as DfResult;
use datafusion_common::arrow::datatypes::{DataType, Schema, SchemaRef as DfSchemaRef};
use datafusion_common::internal_datafusion_err;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::TableProviderFilterPushDown as DfTableProviderFilterPushDown;
use datafusion_expr::TableType as DfTableType;
use datafusion_expr::expr::Expr;
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_plan::ExecutionPlan;
use datatypes::types::json_type::JsonNativeType;
use snafu::ResultExt;
use store_api::storage::ScanRequest;

use crate::error::TablesRecordBatchSnafu;
use crate::table::{TableRef, TableType};

/// Type hints scoped to an independent table scan. Setters report whether the hint changed.
pub trait ScanTypeHintTarget {
    fn with_json_type_hint(&self, types: HashMap<String, JsonNativeType>) -> DfResult<bool>;
    fn with_physical_type_hint(&self, name: String, ty: DataType) -> DfResult<bool>;
}

/// Adapt greptime's [TableRef] to DataFusion's [TableProvider].
pub struct DfTableProviderAdapter {
    table: TableRef,
    scan_req: Arc<Mutex<ScanRequest>>,
}

impl ScanTypeHintTarget for DfTableProviderAdapter {
    fn with_json_type_hint(&self, types: HashMap<String, JsonNativeType>) -> DfResult<bool> {
        Ok(self.lock_request()?.set_json_type_hint(types))
    }

    fn with_physical_type_hint(&self, name: String, ty: DataType) -> DfResult<bool> {
        Ok(self.lock_request()?.set_physical_type_hint(name, ty))
    }
}

impl DfTableProviderAdapter {
    fn lock_request(&self) -> DfResult<MutexGuard<'_, ScanRequest>> {
        self.scan_req
            .lock()
            .map_err(|_| internal_datafusion_err!("Scan request lock is poisoned"))
    }

    pub fn new(table: TableRef) -> Self {
        let preserve_pk_dictionary_encoding =
            supports_pk_dictionary_encoding(&table.table_info().meta.engine);
        Self {
            table,
            scan_req: Arc::new(Mutex::new(ScanRequest {
                preserve_pk_dictionary_encoding,
                ..Default::default()
            })),
        }
    }

    pub fn table(&self) -> TableRef {
        self.table.clone()
    }

    pub fn with_ordering_hint(&self, order_opts: &[OrderOption]) {
        self.scan_req.lock().unwrap().output_ordering = Some(order_opts.to_vec());
    }

    /// Copies existing scan hints into an independent request for this scan.
    pub fn clone_for_scan(&self) -> DfResult<Self> {
        Ok(Self {
            table: self.table.clone(),
            scan_req: Arc::new(Mutex::new(self.lock_request()?.clone())),
        })
    }

    #[cfg(feature = "testing")]
    pub fn get_scan_req(&self) -> ScanRequest {
        self.scan_req.lock().unwrap().clone()
    }
}

/// Returns whether the engine can expose its primary-key strings as dictionaries during scans.
pub fn supports_pk_dictionary_encoding(engine: &str) -> bool {
    matches!(engine, MITO_ENGINE | MITO2_ENGINE | METRIC_ENGINE)
}

/// Returns a schema that dictionary encodes selected UTF-8 columns.
pub fn dictionary_encode_string_columns(
    schema: &DfSchemaRef,
    mut should_encode: impl FnMut(usize) -> bool,
) -> DfSchemaRef {
    let mut changed = false;
    let fields = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if should_encode(index) && field.data_type() == &DataType::Utf8 {
                changed = true;
                Arc::new(field.as_ref().clone().with_data_type(DataType::Dictionary(
                    Box::new(DataType::UInt32),
                    Box::new(DataType::Utf8),
                )))
            } else {
                field.clone()
            }
        })
        .collect::<Vec<_>>();

    if changed {
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    } else {
        schema.clone()
    }
}

impl std::fmt::Debug for DfTableProviderAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DfTableProviderAdapter")
            .field("table", &self.table.table_info.full_table_name())
            .finish()
    }
}

#[async_trait::async_trait]
impl TableProvider for DfTableProviderAdapter {
    fn schema(&self) -> DfSchemaRef {
        let table_info = self.table.table_info();
        let schema = self.table.schema().arrow_schema().clone();
        if !supports_pk_dictionary_encoding(&table_info.meta.engine) {
            return schema;
        }
        let primary_keys = &table_info.meta.primary_key_indices;
        dictionary_encode_string_columns(&schema, |index| primary_keys.contains(&index))
    }

    fn table_type(&self) -> DfTableType {
        match self.table.table_type() {
            TableType::Base => DfTableType::Base,
            TableType::View => DfTableType::View,
            TableType::Temporary => DfTableType::Temporary,
        }
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.table.get_column_default(column)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let filters: Vec<Expr> = filters.iter().map(Clone::clone).collect();
        let request = {
            let mut request = self.scan_req.lock().unwrap();
            request.filters = filters;
            request.projection = projection.cloned();
            request.limit = limit;
            request.clone()
        };

        if let Some(plan) = self.table.scan_to_plan(request.clone())? {
            return Ok(plan);
        }

        let stream = self.table.scan_to_stream(request.clone()).await?;

        // build sort physical expr
        let schema = stream.schema();
        let sort_expr = stream.output_ordering().map(|order_opts| {
            order_opts
                .iter()
                .map(|order_opt| {
                    let col_index = schema.column_index_by_name(&order_opt.name).unwrap();
                    let col_expr = Arc::new(Column::new(&order_opt.name, col_index));
                    PhysicalSortExpr {
                        expr: col_expr,
                        options: order_opt.options,
                    }
                })
                .collect::<Vec<_>>()
        });

        // The stream above is single-use, and a recursive CTE re-executes its
        // recursive term on every iteration.
        let data_source = self.table.data_source();
        let stream_factory: StreamFactoryRef = Arc::new(move || {
            data_source
                .get_stream(request.clone())
                .context(TablesRecordBatchSnafu)
                .map_err(Into::into)
        });

        Ok(Arc::new(
            StreamScanAdapter::new(stream)
                .with_output_ordering(sort_expr)
                .with_stream_factory(stream_factory),
        ))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<DfTableProviderFilterPushDown>> {
        let schema = self.schema();
        let filters = filters.iter().map(|&x| x.clone()).collect::<Vec<_>>();
        Ok(self
            .table
            .supports_filters_pushdown(&filters.iter().collect::<Vec<_>>())
            .map(|v| {
                v.into_iter()
                    .zip(filters.iter())
                    .map(|(ty, expr)| {
                        if !is_scan_local(expr, &schema) {
                            DfTableProviderFilterPushDown::Unsupported
                        } else {
                            ty.into()
                        }
                    })
                    .collect::<Vec<_>>()
            })?)
    }
}

/// Returns true if the expression can be safely evaluated by a remote scan.
/// Rejects outer references and column references unknown to the schema.
fn is_scan_local(expr: &Expr, schema: &DfSchemaRef) -> bool {
    let mut problems = false;
    let _ = expr.apply(|node| match node {
        Expr::OuterReferenceColumn(_, _) => {
            problems = true;
            Ok(TreeNodeRecursion::Stop)
        }
        Expr::Column(col) => {
            if schema.column_with_name(&col.name).is_none() {
                problems = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        }
        _ => Ok(TreeNodeRecursion::Continue),
    });
    !problems
}

#[cfg(test)]
mod tests {
    use datafusion_common::Column as DfColumn;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, SchemaBuilder};

    use super::*;
    use crate::metadata::FilterPushDownType;
    use crate::table::Table;
    use crate::table::numbers::NumbersTable;

    #[test]
    fn dictionary_schema_matches_across_independent_scan_requests() {
        let mut table_info =
            NumbersTable::table_info(42, "metrics".to_string(), MITO_ENGINE.into());
        Arc::make_mut(&mut table_info).meta.schema = Arc::new(
            SchemaBuilder::try_from_columns(vec![
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
                ColumnSchema::new("sample", ConcreteDataType::string_datatype(), true),
            ])
            .unwrap()
            .build()
            .unwrap(),
        );
        let table = Arc::new(Table::new(
            table_info,
            FilterPushDownType::Unsupported,
            NumbersTable::table(42).data_source(),
        ));
        let adapter = DfTableProviderAdapter::new(table);
        let schema = adapter.schema();
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
        );
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema, adapter.schema());
        let independent = adapter.clone_for_scan().unwrap();
        assert_eq!(schema, independent.schema());
        assert!(!Arc::ptr_eq(&adapter.scan_req, &independent.scan_req));
    }

    #[test]
    fn test_is_scan_local_normal_column() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let expr = Expr::Column(DfColumn::new(Some("t"), "x"));
        assert!(is_scan_local(&expr, &schema));
    }

    #[test]
    fn test_is_scan_local_unknown_column() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let expr = Expr::Column(DfColumn::new(Some("t"), "z"));
        assert!(!is_scan_local(&expr, &schema));
    }

    #[test]
    fn test_is_scan_local_outer_ref() {
        use datafusion::arrow::datatypes::Schema;
        use datatypes::arrow::datatypes::{DataType, Field};
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let field = Arc::new(Field::new("x", DataType::Int64, true));
        let expr = Expr::OuterReferenceColumn(field, DfColumn::new(Some("t"), "x"));
        assert!(!is_scan_local(&expr, &schema));
    }
}
