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

use bytes::Bytes;
use catalog_api::CatalogManagerRef;
use common_error::ext::BoxedError;
use common_function::function::FunctionContext;
use common_function::function_registry::FUNCTION_REGISTRY;
use common_query::error::RegisterUdfSnafu;
use common_query::logical_plan::SubstraitPlanDecoder;
use datafusion::catalog::{CatalogProviderList, TableProvider};
use datafusion::common::{DFSchema, DataFusionError, TableReference, not_impl_err, substrait_err};
use datafusion::error::Result;
use datafusion::execution::context::SessionState;
use datafusion::execution::{FunctionRegistry, SessionStateBuilder};
use datafusion::logical_expr::{Extension, LogicalPlan, UserDefinedLogicalNode};
use datafusion_expr::Expr;
use greptime_proto::substrait_extension::MergeScan as PbMergeScan;
use promql::extension_plan::RawSeriesSource;
use promql::functions::register_promql_functions;
use prost::Message;
use session::context::{QueryContext, QueryContextRef};
use snafu::ResultExt;
use store_api::metric_engine_consts::{LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME};
pub use substrait::DefaultSerializer;
#[cfg(test)]
use substrait::SubstraitPlan;
use substrait::df_logical_plan::consumer::{DefaultSubstraitConsumer, SubstraitConsumer};
use substrait::error::{DecodeDfPlanSnafu, DecodeRelSnafu};
use substrait::substrait_proto_df::proto::{
    ExtensionLeafRel, ExtensionMultiRel, ExtensionSingleRel, Plan, Type,
};
use substrait::{DFLogicalSubstraitConvertor, Extensions};

use crate::dist_plan::{MaterializedInput, MergeScanLogicalPlan};
use crate::query_engine::QueryEngineState;

/// Async `MergeScan` payload decoding over DataFusion's default Substrait consumer.
struct MergeScanSubstraitConsumer<'a> {
    inner: DefaultSubstraitConsumer<'a>,
    session_state: &'a SessionState,
    catalog_manager: Option<CatalogManagerRef>,
    payload: bool,
}

impl MergeScanSubstraitConsumer<'_> {
    fn query_ctx(&self) -> QueryContextRef {
        self.session_state
            .config()
            .get_extension()
            .unwrap_or_else(QueryContext::arc)
    }

    async fn decode_payload(&self, payload: Vec<u8>) -> Result<LogicalPlan> {
        decode_plan(Bytes::from(payload), self.session_state, true)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    /// Binds the metric names a [`RawSeriesSource`] takes from the logical tables its scan reads.
    ///
    /// Such a source arrives as the statement that it has no names of its own, not as the names:
    /// the scan's `__table_id` constraint already says which tables it reads, so this resolves each
    /// id once, in the catalog of the engine decoding the plan, and checks that the answer is the
    /// table the constraint names.
    async fn bind_scanned_names(
        &self,
        node: Arc<dyn UserDefinedLogicalNode>,
    ) -> Result<Arc<dyn UserDefinedLogicalNode>> {
        let Some(source) = node.as_any().downcast_ref::<RawSeriesSource>() else {
            return Ok(node);
        };
        if !source.names_from_scan() {
            return Ok(node);
        }
        let Some(manager) = &self.catalog_manager else {
            return Err(DataFusionError::Plan(format!(
                "RawSeriesSource for metric {:?} names its series after the logical tables its \
                 scan reads, and this decoder has no catalog to resolve them",
                source.metric_name()
            )));
        };
        let (scan_table, ids) = source.scanned_tables()?;
        // A bare or partial scan name states only the table, so the namespace the plan was planned
        // in is the request's own.
        let query_ctx = self.query_ctx();
        let scanned = scan_table
            .clone()
            .resolve(query_ctx.current_catalog(), &query_ctx.current_schema());
        let infos = manager
            .table_infos_by_ids(&ids)
            .await
            .map_err(|error| DataFusionError::External(Box::new(BoxedError::new(error))))?;
        if infos.len() != ids.len() {
            return Err(DataFusionError::Plan(format!(
                "the catalog answered {} tables for the {} ids a raw series source names",
                infos.len(),
                ids.len()
            )));
        }
        let mut bindings = Vec::with_capacity(ids.len());
        for (id, info) in ids.into_iter().zip(infos) {
            let Some(info) = info else {
                return Err(DataFusionError::Plan(format!(
                    "the scan of a raw series source names logical table {id}, which this catalog \
                     does not have"
                )));
            };
            // The `__table_id` of a metric-engine physical table names one logical metric table of
            // that table, in the namespace the scan reads, so anything else means the plan and this
            // catalog disagree about the id.
            let on_physical_table = info
                .meta
                .options
                .extra_options
                .get(LOGICAL_TABLE_METADATA_KEY)
                .map(String::as_str);
            if info.table_id() != id
                || info.is_physical_table()
                || info.meta.engine != METRIC_ENGINE_NAME
                || info.catalog_name.as_str() != scanned.catalog.as_ref()
                || info.schema_name.as_str() != scanned.schema.as_ref()
                || on_physical_table != Some(scanned.table.as_ref())
            {
                return Err(DataFusionError::Plan(format!(
                    "the scan of a raw series source names logical table {id}, which is not the \
                     table {scan_table} of engine {METRIC_ENGINE_NAME} that id names"
                )));
            }
            bindings.push((id, Arc::from(info.name.as_str())));
        }
        let bound = RawSeriesSource::try_new_with_bindings(
            bindings,
            source.tags().to_vec(),
            source.fields().to_vec(),
            source.input().clone(),
        )?;
        Ok(Arc::new(bound))
    }
}

#[async_trait::async_trait]
impl SubstraitConsumer for MergeScanSubstraitConsumer<'_> {
    async fn resolve_table_ref(
        &self,
        table_ref: &TableReference,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if !self.payload {
            return self.inner.resolve_table_ref(table_ref).await;
        }

        let query_ctx = self.query_ctx();
        let resolved = table_ref
            .clone()
            .resolve(query_ctx.current_catalog(), &query_ctx.current_schema());
        // Manual states retain DataFusion's own catalog and information-schema behavior.
        let Some(manager) = &self.catalog_manager else {
            return self
                .inner
                .resolve_table_ref(&TableReference::from(resolved))
                .await;
        };
        let catalog_list: Arc<dyn CatalogProviderList> = Arc::new(
            catalog_api::table_source::dummy_catalog::DummyCatalogList::new_with_query_ctx(
                manager.clone(),
                query_ctx,
            ),
        );
        let schema_name = resolved.schema.as_ref();
        let catalog_name = resolved.catalog.as_ref();
        let schema = catalog_list
            .catalog(catalog_name)
            .ok_or_else(|| {
                DataFusionError::Plan(format!("failed to resolve catalog: {catalog_name}"))
            })?
            .schema(schema_name)
            .ok_or_else(|| {
                DataFusionError::Plan(format!("failed to resolve schema: {schema_name}"))
            })?;
        schema.table(&resolved.table).await
    }

    fn get_extensions(&self) -> &Extensions {
        self.inner.get_extensions()
    }

    fn get_function_registry(&self) -> &impl FunctionRegistry {
        self.inner.get_function_registry()
    }

    fn push_outer_schema(&self, schema: Arc<DFSchema>) {
        self.inner.push_outer_schema(schema)
    }

    fn pop_outer_schema(&self) {
        self.inner.pop_outer_schema()
    }

    fn get_outer_schema(&self, steps_out: usize) -> Option<Arc<DFSchema>> {
        self.inner.get_outer_schema(steps_out)
    }

    fn push_lambda_parameters(
        &self,
        lambda_parameters: &[Type],
        input_schema: &DFSchema,
    ) -> Result<Vec<String>> {
        self.inner
            .push_lambda_parameters(lambda_parameters, input_schema)
    }

    fn pop_lambda_parameters(&self) {
        self.inner.pop_lambda_parameters()
    }

    fn lambda_variable(&self, steps_out: usize, field_idx: usize) -> Result<Expr> {
        self.inner.lambda_variable(steps_out, field_idx)
    }

    async fn consume_extension_leaf(&self, rel: &ExtensionLeafRel) -> Result<LogicalPlan> {
        // Unknown and detail-less leaves keep the default consumer's errors.
        let Some(detail) = rel.detail.as_ref() else {
            return self.inner.consume_extension_leaf(rel).await;
        };
        if detail.type_url == MaterializedInput::NAME {
            let batches = MaterializedInput::decode_batches(detail.value.as_ref())?;
            let schema = batches
                .first()
                .map(|b| b.schema())
                .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));
            let schema = DFSchema::try_from(schema.as_ref().clone())?;
            return Ok(MaterializedInput::new(Arc::new(schema), batches).into_logical_plan());
        }
        if detail.type_url != MergeScanLogicalPlan::name() {
            return self.inner.consume_extension_leaf(rel).await;
        }

        let merge_scan = PbMergeScan::decode(detail.value.as_ref()).map_err(|e| {
            DataFusionError::Substrait(format!("Failed to decode the MergeScan plan node: {e}"))
        })?;

        let input = self.decode_payload(merge_scan.input).await?;

        Ok(MergeScanLogicalPlan::new(input, merge_scan.is_placeholder).into_logical_plan())
    }

    // Keep child dispatch on this consumer; delegating the parent bypasses async MergeScan decoding.
    async fn consume_extension_single(&self, rel: &ExtensionSingleRel) -> Result<LogicalPlan> {
        let Some(detail) = &rel.detail else {
            return substrait_err!("Unexpected empty detail in ExtensionSingleRel");
        };
        let plan = self
            .session_state
            .serializer_registry()
            .deserialize_logical_plan(&detail.type_url, &detail.value)?;
        let Some(input_rel) = &rel.input else {
            return substrait_err!(
                "ExtensionSingleRel missing input rel, try using ExtensionLeafRel instead"
            );
        };
        let input_plan = self.consume_rel(input_rel).await?;
        let plan = plan.with_exprs_and_inputs(plan.expressions(), vec![input_plan])?;
        let plan = self.bind_scanned_names(plan).await?;
        Ok(LogicalPlan::Extension(Extension { node: plan }))
    }

    // Multi-input extension children likewise need this consumer's dispatch.
    async fn consume_extension_multi(&self, rel: &ExtensionMultiRel) -> Result<LogicalPlan> {
        let Some(detail) = &rel.detail else {
            return substrait_err!("Unexpected empty detail in ExtensionMultiRel");
        };
        let plan = self
            .session_state
            .serializer_registry()
            .deserialize_logical_plan(&detail.type_url, &detail.value)?;
        let mut inputs = Vec::with_capacity(rel.inputs.len());
        for input in &rel.inputs {
            let input_plan = self.consume_rel(input).await?;
            inputs.push(input_plan);
        }
        let plan = plan.with_exprs_and_inputs(plan.expressions(), inputs)?;
        Ok(LogicalPlan::Extension(Extension { node: plan }))
    }
}

/// Decode with async MergeScan handling, preserving the default consumer's extension checks.
async fn decode_plan(
    bytes: Bytes,
    state: &SessionState,
    payload: bool,
) -> substrait::error::Result<LogicalPlan> {
    let plan = Plan::decode(bytes).context(DecodeRelSnafu)?;
    let extensions = Extensions::try_from(&plan.extensions).context(DecodeDfPlanSnafu)?;
    if !extensions.type_variations.is_empty() {
        return not_impl_err!("Type variation extensions are not supported")
            .context(DecodeDfPlanSnafu);
    }

    let catalog_manager = state
        .config()
        .get_extension::<QueryEngineState>()
        .map(|engine_state| engine_state.catalog_manager().clone());
    let consumer = MergeScanSubstraitConsumer {
        inner: DefaultSubstraitConsumer::new(&extensions, state),
        session_state: state,
        catalog_manager,
        payload,
    };

    DFLogicalSubstraitConvertor
        .decode_with_consumer(&plan, state, &consumer)
        .await
}

/// The datafusion `[LogicalPlan]` decoder.
pub struct DefaultPlanDecoder {
    session_state: SessionState,
    query_ctx: QueryContextRef,
}

impl DefaultPlanDecoder {
    pub fn new(
        session_state: SessionState,
        query_ctx: &QueryContextRef,
    ) -> crate::error::Result<Self> {
        Ok(Self {
            session_state,
            query_ctx: query_ctx.clone(),
        })
    }
}

/// Registers Greptime functions after building the request decoder state.
///
/// DataFusion aliases can rebind Greptime `date_format` to built-in `to_char`; registration must
/// happen after `SessionStateBuilder::build` on the state that decodes the request plan.
fn register_greptime_functions(
    session_state: &mut SessionState,
    query_ctx: &QueryContextRef,
) -> common_query::error::Result<()> {
    for func in FUNCTION_REGISTRY.scalar_functions() {
        let udf = func.provide(FunctionContext {
            query_ctx: query_ctx.clone(),
            state: Default::default(),
        });
        session_state
            .register_udf(Arc::new(udf))
            .context(RegisterUdfSnafu { name: func.name() })?;
    }

    for func in FUNCTION_REGISTRY.aggregate_functions() {
        let name = func.name().to_string();
        session_state
            .register_udaf(Arc::new(func))
            .context(RegisterUdfSnafu { name })?;
    }

    register_promql_functions(session_state);

    Ok(())
}

#[async_trait::async_trait]
impl SubstraitPlanDecoder for DefaultPlanDecoder {
    async fn decode(
        &self,
        message: bytes::Bytes,
        catalog_list: Arc<dyn CatalogProviderList>,
        optimize: bool,
    ) -> common_query::error::Result<LogicalPlan> {
        let mut session_state = SessionStateBuilder::new_from_existing(self.session_state.clone())
            .with_serializer_registry(Arc::new(DefaultSerializer))
            .with_catalog_list(catalog_list)
            .build();
        // Re-register after the build to avoid Greptime UDF alias collisions.
        register_greptime_functions(&mut session_state, &self.query_ctx)?;

        let logical_plan = decode_plan(message, &session_state, false)
            .await
            .map_err(BoxedError::new)
            .context(common_query::error::DecodePlanSnafu)?;

        if optimize {
            self.session_state
                .optimize(&logical_plan)
                .map_err(Into::into)
        } else {
            Ok(logical_plan)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::{AtomicBool, Ordering};

    use catalog::error::Result as CatalogResult;
    use catalog::memory::MemoryCatalogManager;
    use catalog::{CatalogManager, RegisterTableRequest};
    use catalog_api::table_source::dummy_catalog::DummyCatalogList as RegionCatalogList;
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, NUMBERS_TABLE_ID};
    use common_function::aggrs::aggr_wrapper::StateWrapper;
    use common_function::aggrs::aggr_wrapper::fix_order::FixStateUdafOrderingAnalyzer;
    use common_query::logical_plan::SubstraitPlanDecoderRef;
    use common_query::native_histogram::native_histogram_value_type;
    use common_time::Timezone;
    use datafusion::catalog::TableProvider;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::datasource::MemTable;
    use datafusion::logical_expr::Extension;
    use datafusion::optimizer::AnalyzerRule;
    use datafusion_expr::expr::{AggregateFunction, Cast, InSubquery, ScalarFunction, Sort};
    use datafusion_expr::{
        AggregateUDF, Expr, LogicalPlanBuilder, LogicalTableSource, ScalarUDF, Subquery,
        UserDefinedLogicalNode, col, lit,
    };
    use datatypes::arrow::datatypes::{
        DataType as ArrowDataType, Field, Schema, SchemaRef, TimeUnit,
    };
    use datatypes::data_type::DataType;
    use datatypes::prelude::ConcreteDataType;
    use futures::stream::BoxStream;
    use promql::extension_plan::{RangeManipulate, SeriesNormalize, UnionDistinctOn};
    use promql::functions::{
        MixedRange, NativeHistogramAggAvg, NativeHistogramAggSum, NativeHistogramCount,
        NativeHistogramDrop, PromqlFloatToString,
    };
    use session::context::QueryContext;
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TABLE_ID_COLUMN_NAME, PHYSICAL_TABLE_METADATA_KEY,
    };
    use table::TableRef;
    use table::metadata::{TableId, TableInfoRef};
    use table::table::numbers::{NUMBERS_TABLE_NAME, NumbersTable};

    use super::*;
    use crate::QueryEngineFactory;
    use crate::dummy_catalog::DummyCatalogList;
    use crate::optimizer::test_util::mock_table_provider;
    use crate::options::QueryOptions;

    fn mock_plan(schema: SchemaRef) -> LogicalPlan {
        let table_source = LogicalTableSource::new(schema);
        let projection = None;
        let builder =
            LogicalPlanBuilder::scan("devices", Arc::new(table_source), projection).unwrap();

        builder
            .filter(col("k0").eq(lit("hello")))
            .unwrap()
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_serializer_decode_plan() {
        let catalog_list = catalog::memory::new_memory_catalog_manager().unwrap();
        let factory = QueryEngineFactory::new(
            catalog_list,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        );

        let engine = factory.query_engine();

        let table_provider = Arc::new(mock_table_provider(1.into()));
        let plan = mock_plan(table_provider.schema().clone());

        let bytes = DFLogicalSubstraitConvertor
            .encode(&plan, DefaultSerializer)
            .unwrap();

        let plan_decoder = engine
            .engine_context(QueryContext::arc())
            .unwrap()
            .new_plan_decoder()
            .unwrap();
        let catalog_list = Arc::new(DummyCatalogList::with_table_provider(table_provider));

        let decode_plan = plan_decoder
            .decode(bytes, catalog_list, false)
            .await
            .unwrap();

        assert_eq!(
            "Filter: devices.k0 = Utf8(\"hello\")
  TableScan: devices",
            decode_plan.to_string(),
        );
    }

    #[tokio::test]
    async fn test_serializer_decode_native_histogram_udf() {
        let catalog_list = catalog::memory::new_memory_catalog_manager().unwrap();
        let factory = QueryEngineFactory::new(
            catalog_list,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        );
        let engine = factory.query_engine();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "histogram",
            native_histogram_value_type().as_arrow_type(),
            true,
        )]));
        let plan = LogicalPlanBuilder::scan(
            "devices",
            Arc::new(LogicalTableSource::new(schema.clone())),
            None,
        )
        .unwrap()
        .aggregate(
            Vec::<Expr>::new(),
            vec![
                Arc::new(NativeHistogramAggSum::aggregate_udf())
                    .call(vec![col("histogram")])
                    .alias("sum"),
                Arc::new(NativeHistogramAggAvg::aggregate_udf())
                    .call(vec![col("histogram")])
                    .alias("avg"),
            ],
        )
        .unwrap()
        .project(vec![
            Expr::ScalarFunction(ScalarFunction {
                func: Arc::new(NativeHistogramCount::scalar_udf()),
                args: vec![col("sum")],
            }),
            Expr::ScalarFunction(ScalarFunction {
                func: Arc::new(NativeHistogramDrop::bool_false_udf(
                    "ignored annotation".to_string(),
                    None,
                )),
                args: vec![col("sum")],
            }),
            Expr::ScalarFunction(ScalarFunction {
                func: Arc::new(NativeHistogramDrop::bool_true_udf(
                    "ignored annotation".to_string(),
                    None,
                )),
                args: vec![col("sum")],
            }),
            Expr::ScalarFunction(ScalarFunction {
                func: Arc::new(NativeHistogramDrop::float_null_udf(
                    "ignored annotation".to_string(),
                    None,
                )),
                args: vec![col("sum")],
            }),
            Expr::ScalarFunction(ScalarFunction {
                func: Arc::new(PromqlFloatToString::scalar_udf()),
                args: vec![lit(2.0)],
            }),
        ])
        .unwrap()
        .build()
        .unwrap();
        let bytes = DFLogicalSubstraitConvertor
            .encode(&plan, DefaultSerializer)
            .unwrap();
        let table_provider = Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap());
        let plan_decoder = engine
            .engine_context(QueryContext::arc())
            .unwrap()
            .new_plan_decoder()
            .unwrap();

        let decoded = plan_decoder
            .decode(
                bytes,
                Arc::new(DummyCatalogList::with_table_provider(table_provider)),
                false,
            )
            .await
            .unwrap();

        let decoded = decoded.to_string();
        assert!(decoded.contains("prom_native_histogram_count"));
        assert!(decoded.contains("prom_native_histogram_drop_bool"));
        assert!(decoded.contains("prom_native_histogram_keep_bool"));
        assert!(decoded.contains("prom_native_histogram_drop_float"));
        assert!(decoded.contains(NativeHistogramAggSum::name()));
        assert!(decoded.contains(NativeHistogramAggAvg::name()));
        assert!(decoded.contains(PromqlFloatToString::name()));

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                ArrowDataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("float", ArrowDataType::Float64, true),
            Field::new(
                "histogram",
                native_histogram_value_type().as_arrow_type(),
                true,
            ),
        ]));
        let input = LogicalPlanBuilder::scan(
            "devices",
            Arc::new(LogicalTableSource::new(schema.clone())),
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        let input = LogicalPlan::Extension(Extension {
            node: Arc::new(
                RangeManipulate::new(
                    0,
                    1000,
                    1000,
                    0,
                    1000,
                    "timestamp".to_string(),
                    vec!["float".to_string(), "histogram".to_string()],
                    input,
                )
                .unwrap(),
            ),
        });
        let plan = LogicalPlanBuilder::from(input)
            .project(vec![
                Expr::ScalarFunction(ScalarFunction {
                    func: Arc::new(MixedRange::float_udf(None)),
                    args: vec![
                        lit("last_over_time"),
                        col("timestamp_range"),
                        col("float"),
                        col("histogram"),
                    ],
                })
                .alias("mixed_float"),
                Expr::ScalarFunction(ScalarFunction {
                    func: Arc::new(MixedRange::histogram_udf(None)),
                    args: vec![
                        lit("last_over_time"),
                        col("timestamp_range"),
                        col("float"),
                        col("histogram"),
                    ],
                })
                .alias("mixed_histogram"),
            ])
            .unwrap()
            .build()
            .unwrap();
        let bytes = DFLogicalSubstraitConvertor
            .encode(&plan, DefaultSerializer)
            .unwrap();
        let table_provider = Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap());
        let decoded = plan_decoder
            .decode(
                bytes,
                Arc::new(DummyCatalogList::with_table_provider(table_provider)),
                false,
            )
            .await
            .unwrap()
            .to_string();
        assert!(decoded.contains("prom_mixed_range_float"));
        assert!(decoded.contains("prom_mixed_range_histogram"));
    }

    #[tokio::test]
    async fn test_serializer_decode_merge_scan() {
        let engine = QueryEngineFactory::new(
            numbers_catalog_manager(),
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let plan = merge_scan(numbers_scan(), true);
        let decoded = plan_decoder(engine.as_ref())
            .decode(encode_plan(&plan), request_catalog_list(), false)
            .await
            .unwrap();

        let LogicalPlan::Extension(extension) = &decoded else {
            panic!("Expect a MergeScan plan, got: {decoded}");
        };
        let merge_scan = extension
            .node
            .as_any()
            .downcast_ref::<MergeScanLogicalPlan>()
            .expect("Expect a MergeScan plan node");
        assert!(merge_scan.is_placeholder());
        assert_eq!(merge_scan.input().to_string(), numbers_scan().to_string());
    }

    /// Payload table binding uses the engine catalog, not the request catalog.
    #[tokio::test]
    async fn test_serializer_decode_merge_scan_with_engine_catalog() {
        let engine = QueryEngineFactory::new(
            numbers_catalog_manager(),
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let decoded = plan_decoder(engine.as_ref())
            .decode(
                encode_plan(&merge_scan(numbers_scan(), false)),
                request_catalog_list(),
                false,
            )
            .await
            .unwrap();

        let LogicalPlan::Extension(extension) = &decoded else {
            panic!("Expect a MergeScan plan, got: {decoded}");
        };
        let merge_scan = extension
            .node
            .as_any()
            .downcast_ref::<MergeScanLogicalPlan>()
            .expect("Expect a MergeScan plan node");
        let LogicalPlan::TableScan(scan) = merge_scan.input() else {
            panic!("Expect a table scan, got: {}", merge_scan.input());
        };
        assert_eq!(scan.table_name.table(), NUMBERS_TABLE_NAME);
        assert_eq!(scan.source.schema().fields().len(), 1);
        assert_eq!(scan.source.schema().field(0).name(), "number");
    }

    /// Nested `MergeScan` payloads decode recursively.
    #[tokio::test]
    async fn test_serializer_decode_nested_merge_scan() {
        let engine = QueryEngineFactory::new(
            numbers_catalog_manager(),
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let inner = merge_scan(numbers_scan(), false);
        let input = LogicalPlanBuilder::from(inner)
            .filter(col("number").lt(lit(10u32)))
            .unwrap()
            .build()
            .unwrap();
        let plan = merge_scan(input, false);

        let decoded = plan_decoder(engine.as_ref())
            .decode(encode_plan(&plan), request_catalog_list(), false)
            .await
            .unwrap();

        assert_eq!(decoded.to_string(), plan.to_string());
        assert_eq!(decoded.to_string().matches("MergeScan [").count(), 2);
    }

    fn greptime_date_format_udf(query_ctx: &QueryContextRef) -> Arc<ScalarUDF> {
        FUNCTION_REGISTRY
            .get_function("date_format")
            .expect("`date_format` is a function of GreptimeDB")
            .provide(FunctionContext {
                query_ctx: query_ctx.clone(),
                state: Default::default(),
            })
            .into()
    }

    /// Uses a non-default timezone to distinguish the Greptime implementation.
    fn date_format_query_ctx() -> QueryContextRef {
        let query_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        query_ctx.set_timezone(Timezone::from_tz_string("Asia/Shanghai").unwrap());
        Arc::new(query_ctx)
    }

    fn greptime_date_format_expr(query_ctx: &QueryContextRef, timestamp: Expr) -> Expr {
        Expr::ScalarFunction(ScalarFunction {
            func: greptime_date_format_udf(query_ctx),
            args: vec![timestamp, lit("%Y-%m-%d %H:%i:%S")],
        })
    }

    /// Includes `MergeScan` payload expressions, which are not node inputs.
    fn scalar_functions_of(plan: &LogicalPlan) -> Vec<Arc<ScalarUDF>> {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};

        let mut udfs = Vec::new();
        for expr in plan.expressions() {
            expr.apply(|expr| {
                if let Expr::ScalarFunction(func) = expr {
                    udfs.push(Arc::clone(&func.func));
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        }

        if let LogicalPlan::Extension(extension) = plan
            && let Some(merge_scan) = extension
                .node
                .as_any()
                .downcast_ref::<MergeScanLogicalPlan>()
        {
            udfs.extend(scalar_functions_of(merge_scan.input()));
        }

        for input in plan.inputs() {
            udfs.extend(scalar_functions_of(input));
        }

        udfs
    }

    /// Asserts the Greptime `date_format` binding rather than DataFusion's `to_char` alias.
    fn assert_only_function_is_greptime_date_format(
        plan: &LogicalPlan,
        query_ctx: &QueryContextRef,
    ) {
        let udfs = scalar_functions_of(plan);
        assert_eq!(udfs.len(), 1, "expected one function in: {plan}");

        let udf = &udfs[0];
        assert_eq!(udf.name(), "date_format", "got: {plan}");
        assert_eq!(
            udf.as_ref(),
            greptime_date_format_udf(query_ctx).as_ref(),
            "`date_format` is not bound to the implementation of GreptimeDB: {plan}"
        );
    }

    /// Request state registration keeps Greptime `date_format` ahead of DataFusion aliases.
    #[tokio::test]
    async fn test_serializer_decode_keeps_greptime_date_format() {
        // Repeat to expose nondeterministic function-registration order.
        for _ in 0..8 {
            let catalog_list = catalog::memory::new_memory_catalog_manager().unwrap();
            let factory = QueryEngineFactory::new(
                catalog_list,
                None,
                None,
                None,
                None,
                false,
                QueryOptions::default(),
            );
            let engine = factory.query_engine();

            let table_provider = Arc::new(mock_table_provider(1.into()));
            let query_ctx = date_format_query_ctx();
            let plan = LogicalPlanBuilder::scan(
                "devices",
                Arc::new(LogicalTableSource::new(table_provider.schema().clone())),
                None,
            )
            .unwrap()
            .project(vec![greptime_date_format_expr(&query_ctx, col("ts"))])
            .unwrap()
            .build()
            .unwrap();

            let bytes = DFLogicalSubstraitConvertor
                .encode(&plan, DefaultSerializer)
                .unwrap();
            let plan_decoder = engine
                .engine_context(query_ctx.clone())
                .unwrap()
                .new_plan_decoder()
                .unwrap();
            let decoded = plan_decoder
                .decode(
                    bytes,
                    Arc::new(DummyCatalogList::with_table_provider(table_provider)),
                    false,
                )
                .await
                .unwrap();

            assert_only_function_is_greptime_date_format(&decoded, &query_ctx);
        }
    }

    /// Nested payload decoding retains the Greptime `date_format` binding.
    #[tokio::test]
    async fn test_serializer_decode_merge_scan_payload_keeps_greptime_date_format() {
        let catalog_manager = catalog::memory::new_memory_catalog_manager().unwrap();
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: NUMBERS_TABLE_NAME.to_string(),
                table_id: NUMBERS_TABLE_ID,
                table: NumbersTable::table(NUMBERS_TABLE_ID),
            })
            .unwrap();

        for _ in 0..8 {
            let factory = QueryEngineFactory::new(
                catalog_manager.clone(),
                None,
                None,
                None,
                None,
                false,
                QueryOptions::default(),
            );
            let engine = factory.query_engine();
            let query_ctx = date_format_query_ctx();

            let input = LogicalPlanBuilder::scan(
                NUMBERS_TABLE_NAME,
                Arc::new(LogicalTableSource::new(
                    NumbersTable::schema().arrow_schema().clone(),
                )),
                None,
            )
            .unwrap()
            .project(vec![greptime_date_format_expr(
                &query_ctx,
                Expr::Cast(Cast::new(
                    Box::new(col("number")),
                    ArrowDataType::Timestamp(TimeUnit::Millisecond, None),
                )),
            )])
            .unwrap()
            .build()
            .unwrap();
            let plan = MergeScanLogicalPlan::new(input, false).into_logical_plan();

            let bytes = DFLogicalSubstraitConvertor
                .encode(&plan, DefaultSerializer)
                .unwrap();
            let plan_decoder = engine
                .engine_context(query_ctx.clone())
                .unwrap()
                .new_plan_decoder()
                .unwrap();
            let catalog_list = Arc::new(DummyCatalogList::with_table_provider(Arc::new(
                mock_table_provider(1.into()),
            )));

            let decoded = plan_decoder
                .decode(bytes, catalog_list, false)
                .await
                .unwrap();

            let LogicalPlan::Extension(extension) = &decoded else {
                panic!("Expect a MergeScan plan, got: {decoded}");
            };
            let merge_scan = extension
                .node
                .as_any()
                .downcast_ref::<MergeScanLogicalPlan>()
                .expect("Expect a MergeScan plan node");

            assert_only_function_is_greptime_date_format(merge_scan.input(), &query_ctx);
        }
    }

    /// Registers a `numbers` table in a memory catalog manager.
    fn numbers_catalog_manager() -> CatalogManagerRef {
        let catalog_manager = catalog::memory::new_memory_catalog_manager().unwrap();
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: NUMBERS_TABLE_NAME.to_string(),
                table_id: NUMBERS_TABLE_ID,
                table: NumbersTable::table(NUMBERS_TABLE_ID),
            })
            .unwrap();
        catalog_manager
    }

    /// Scan plan over the `numbers` schema shared by the fixtures below.
    fn numbers_scan() -> LogicalPlan {
        LogicalPlanBuilder::scan(
            NUMBERS_TABLE_NAME,
            Arc::new(LogicalTableSource::new(
                NumbersTable::schema().arrow_schema().clone(),
            )),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    fn merge_scan(input: LogicalPlan, is_placeholder: bool) -> LogicalPlan {
        MergeScanLogicalPlan::new(input, is_placeholder).into_logical_plan()
    }

    fn encode_plan(plan: &LogicalPlan) -> Bytes {
        DFLogicalSubstraitConvertor
            .encode(plan, DefaultSerializer)
            .unwrap()
    }

    fn plan_decoder(engine: &dyn crate::QueryEngine) -> SubstraitPlanDecoderRef {
        engine
            .engine_context(QueryContext::arc())
            .unwrap()
            .new_plan_decoder()
            .unwrap()
    }

    /// The decoder a region reads a request's plan with: the engine's state, under the catalog and
    /// schema of the request rather than DataFusion's own defaults, resolving tables through the
    /// engine's catalog manager.
    fn region_plan_decoder(
        engine: &dyn crate::QueryEngine,
        query_ctx: &QueryContextRef,
    ) -> SubstraitPlanDecoderRef {
        let mut state = SessionStateBuilder::new_from_existing(
            engine
                .engine_context(query_ctx.clone())
                .unwrap()
                .state()
                .clone(),
        )
        .build();
        let catalog = &mut state.config_mut().options_mut().catalog;
        catalog.default_catalog = query_ctx.current_catalog().to_string();
        catalog.default_schema = query_ctx.current_schema();
        Arc::new(DefaultPlanDecoder::new(state, query_ctx).unwrap())
    }

    /// Request catalog that resolves any table to a provider payload resolution must not use.
    fn request_catalog_list() -> Arc<dyn CatalogProviderList> {
        Arc::new(DummyCatalogList::with_table_provider(Arc::new(
            mock_table_provider(1.into()),
        )))
    }

    /// Payload resolution preserves context and explicit catalog/schema components.
    #[tokio::test]
    async fn test_serializer_decode_payload_observes_catalog_and_query_context() {
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let inner = catalog::memory::new_memory_catalog_manager().unwrap();
        let manager: CatalogManagerRef = Arc::new(InterceptingCatalogManager {
            inner,
            resolution: TableResolution::ObserveContext(observed.clone()),
        });
        let mut resolver_ctx = QueryContext::arc();
        Arc::make_mut(&mut resolver_ctx).set_current_catalog("request_cat");
        Arc::make_mut(&mut resolver_ctx).set_current_schema("request_schema");
        let engine = QueryEngineFactory::new(
            manager,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let mut state = engine
            .engine_context(resolver_ctx.clone())
            .unwrap()
            .state()
            .clone();
        state.config_mut().set_extension(resolver_ctx);
        let extensions = Extensions::default();
        let consumer = MergeScanSubstraitConsumer {
            inner: DefaultSubstraitConsumer::new(&extensions, &state),
            session_state: &state,
            catalog_manager: state
                .config()
                .get_extension::<QueryEngineState>()
                .map(|s| s.catalog_manager().clone()),
            payload: true,
        };
        for reference in [
            TableReference::bare(NUMBERS_TABLE_NAME),
            TableReference::partial("explicit_schema", NUMBERS_TABLE_NAME),
            TableReference::full(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
                NUMBERS_TABLE_NAME,
            ),
        ] {
            consumer
                .resolve_table_ref(&reference)
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(
            *observed.lock().unwrap(),
            vec![
                [
                    "request_cat".to_string(),
                    "request_schema".to_string(),
                    NUMBERS_TABLE_NAME.to_string(),
                    "request_cat".to_string(),
                    "request_schema".to_string(),
                ],
                [
                    "request_cat".to_string(),
                    "explicit_schema".to_string(),
                    NUMBERS_TABLE_NAME.to_string(),
                    "request_cat".to_string(),
                    "request_schema".to_string(),
                ],
                [
                    DEFAULT_CATALOG_NAME.to_string(),
                    DEFAULT_SCHEMA_NAME.to_string(),
                    NUMBERS_TABLE_NAME.to_string(),
                    "request_cat".to_string(),
                    "request_schema".to_string(),
                ],
            ],
        );
    }

    /// How [`InterceptingCatalogManager`] resolves payload tables.
    enum TableResolution {
        /// Records catalog lookup and request context values.
        ObserveContext(Arc<std::sync::Mutex<Vec<[String; 5]>>>),
        /// Resolves once another task on the caller runtime signals.
        AwaitSignal {
            notify: Arc<tokio::sync::Notify>,
            entered: Arc<AtomicBool>,
        },
    }

    /// Engine catalog manager that takes over `table` resolution while delegating the rest.
    struct InterceptingCatalogManager {
        inner: CatalogManagerRef,
        resolution: TableResolution,
    }

    #[async_trait::async_trait]
    impl CatalogManager for InterceptingCatalogManager {
        fn as_any(&self) -> &dyn Any {
            self.inner.as_any()
        }

        async fn catalog_names(&self) -> CatalogResult<Vec<String>> {
            self.inner.catalog_names().await
        }

        async fn schema_names(
            &self,
            catalog: &str,
            query_ctx: Option<&QueryContext>,
        ) -> CatalogResult<Vec<String>> {
            self.inner.schema_names(catalog, query_ctx).await
        }

        async fn table_names(
            &self,
            catalog: &str,
            schema: &str,
            query_ctx: Option<&QueryContext>,
        ) -> CatalogResult<Vec<String>> {
            self.inner.table_names(catalog, schema, query_ctx).await
        }

        async fn catalog_exists(&self, catalog: &str) -> CatalogResult<bool> {
            self.inner.catalog_exists(catalog).await
        }

        async fn schema_exists(
            &self,
            catalog: &str,
            schema: &str,
            query_ctx: Option<&QueryContext>,
        ) -> CatalogResult<bool> {
            self.inner.schema_exists(catalog, schema, query_ctx).await
        }

        async fn table_exists(
            &self,
            catalog: &str,
            schema: &str,
            table: &str,
            query_ctx: Option<&QueryContext>,
        ) -> CatalogResult<bool> {
            self.inner
                .table_exists(catalog, schema, table, query_ctx)
                .await
        }

        async fn table(
            &self,
            catalog: &str,
            schema: &str,
            table_name: &str,
            query_ctx: Option<&QueryContext>,
        ) -> CatalogResult<Option<TableRef>> {
            match &self.resolution {
                TableResolution::ObserveContext(observed) => {
                    let query_ctx = query_ctx.unwrap();
                    observed.lock().unwrap().push([
                        catalog.to_string(),
                        schema.to_string(),
                        table_name.to_string(),
                        query_ctx.current_catalog().to_string(),
                        query_ctx.current_schema(),
                    ]);
                    Ok(Some(NumbersTable::table(NUMBERS_TABLE_ID)))
                }

                TableResolution::AwaitSignal { notify, entered } => {
                    entered.store(true, Ordering::SeqCst);
                    notify.notified().await;
                    self.inner
                        .table(catalog, schema, table_name, query_ctx)
                        .await
                }
            }
        }

        async fn table_info_by_id(&self, table_id: TableId) -> CatalogResult<Option<TableInfoRef>> {
            self.inner.table_info_by_id(table_id).await
        }

        async fn tables_by_ids(
            &self,
            catalog: &str,
            schema: &str,
            table_ids: &[TableId],
        ) -> CatalogResult<Vec<TableRef>> {
            self.inner.tables_by_ids(catalog, schema, table_ids).await
        }

        fn tables<'a>(
            &'a self,
            catalog: &'a str,
            schema: &'a str,
            query_ctx: Option<&'a QueryContext>,
        ) -> BoxStream<'a, CatalogResult<TableRef>> {
            self.inner.tables(catalog, schema, query_ctx)
        }
    }

    fn engine_with_intercepting_catalog(
        resolution: TableResolution,
    ) -> Arc<dyn crate::QueryEngine> {
        let catalog_manager: CatalogManagerRef = Arc::new(InterceptingCatalogManager {
            inner: numbers_catalog_manager(),
            resolution,
        });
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

    /// A payload lookup parked on a caller-runtime task must keep the decode async.
    ///
    /// The engine catalog resolves only once a task spawned on this runtime signals it, so a
    /// blocking bridge would deadlock the test instead of decoding.
    #[tokio::test(flavor = "current_thread")]
    async fn test_serializer_decode_merge_scan_awaits_caller_runtime_task() {
        let notify = Arc::new(tokio::sync::Notify::new());
        let entered = Arc::new(AtomicBool::new(false));
        let engine = engine_with_intercepting_catalog(TableResolution::AwaitSignal {
            notify: notify.clone(),
            entered: entered.clone(),
        });
        let plan = merge_scan(numbers_scan(), false);
        let bytes = encode_plan(&plan);

        let decoder = plan_decoder(engine.as_ref());
        let mut decode = Box::pin(decoder.decode(bytes, request_catalog_list(), false));
        // First poll reaches the payload table lookup, which waits for the signal below.
        assert!(futures::poll!(decode.as_mut()).is_pending());
        assert!(entered.load(Ordering::SeqCst));

        let signal = tokio::spawn(async move {
            notify.notify_waiters();
        });
        tokio::task::yield_now().await;
        let decoded = decode.await.unwrap();
        signal.await.unwrap();

        assert_eq!(decoded.to_string(), plan.to_string());
    }

    /// A missing engine-catalog table does not fall back to the usable request catalog.
    #[tokio::test]
    async fn test_serializer_decode_missing_engine_catalog_table() {
        let missing_manager: CatalogManagerRef =
            catalog::memory::new_memory_catalog_manager().unwrap();
        let engine = QueryEngineFactory::new(
            missing_manager,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let bytes = encode_plan(&merge_scan(numbers_scan(), false));

        let err = plan_decoder(engine.as_ref())
            .decode(bytes, request_catalog_list(), false)
            .await
            .unwrap_err();

        let err = format!("{err:?}");
        assert!(
            err.contains("Table not found: greptime.public.numbers"),
            "unexpected error: {err}"
        );
    }

    /// Manual states use their own catalog and query-context defaults for payloads.
    #[tokio::test]
    async fn test_serializer_decode_manual_state_keeps_extension_registry() {
        let manager = catalog::memory::new_memory_catalog_manager().unwrap();
        manager.register_catalog_sync("manual_cat").unwrap();
        manager
            .register_schema_sync(catalog::RegisterSchemaRequest {
                catalog: "manual_cat".to_string(),
                schema: "manual_schema".to_string(),
            })
            .unwrap();
        manager
            .register_table_sync(RegisterTableRequest {
                catalog: "manual_cat".to_string(),
                schema: "manual_schema".to_string(),
                table_name: NUMBERS_TABLE_NAME.to_string(),
                table_id: NUMBERS_TABLE_ID,
                table: NumbersTable::table(NUMBERS_TABLE_ID),
            })
            .unwrap();
        let query_ctx = Arc::new(QueryContext::with("manual_cat", "manual_schema"));
        let mut config = datafusion::execution::context::SessionConfig::new()
            .with_information_schema(true)
            .with_default_catalog_and_schema("manual_cat", "manual_schema");
        config.set_extension(query_ctx.clone());
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(config)
            .build();
        let decoder = DefaultPlanDecoder::new(state, &query_ctx).unwrap();
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(SeriesNormalize::new(
                0,
                "number",
                false,
                Vec::new(),
                merge_scan(numbers_scan(), false),
            )),
        });
        let request_catalog = Arc::new(
            catalog::table_source::dummy_catalog::DummyCatalogList::new_with_query_ctx(
                manager, query_ctx,
            ),
        );
        let decoded = decoder
            .decode(encode_plan(&plan), request_catalog, false)
            .await
            .unwrap();

        assert_eq!(decoded.to_string(), plan.to_string());
        assert_eq!(decoded.schema().as_arrow(), plan.schema().as_arrow());
    }

    /// `MergeScan` decodes under an ordinary single-input extension parent.
    #[tokio::test]
    async fn test_serializer_decode_merge_scan_under_series_normalize() {
        let outer = merge_scan(numbers_scan(), false);
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(SeriesNormalize::new(
                0,
                "number",
                false,
                Vec::new(),
                outer.clone(),
            )),
        });
        let bytes = encode_plan(&plan);

        let decoded = plan_decoder(
            QueryEngineFactory::new(
                numbers_catalog_manager(),
                None,
                None,
                None,
                None,
                false,
                QueryOptions::default(),
            )
            .query_engine()
            .as_ref(),
        )
        .decode(bytes, request_catalog_list(), false)
        .await
        .unwrap();

        let LogicalPlan::Extension(extension) = &decoded else {
            panic!("Expect a SeriesNormalize plan, got: {decoded}");
        };
        let normalize = extension
            .node
            .as_any()
            .downcast_ref::<SeriesNormalize>()
            .expect("Expect a SeriesNormalize plan node");
        assert_eq!(normalize.inputs()[0].to_string(), outer.to_string());
    }

    /// `MergeScan` decodes under an ordinary multi-input extension parent.
    #[tokio::test]
    async fn test_serializer_decode_merge_scan_under_union_distinct_on() {
        let left = merge_scan(numbers_scan(), false);
        let right = merge_scan(numbers_scan(), true);
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(
                UnionDistinctOn::try_new(left.clone(), right.clone(), vec![], 0).unwrap(),
            ),
        });
        let bytes = encode_plan(&plan);

        let decoded = plan_decoder(
            QueryEngineFactory::new(
                numbers_catalog_manager(),
                None,
                None,
                None,
                None,
                false,
                QueryOptions::default(),
            )
            .query_engine()
            .as_ref(),
        )
        .decode(bytes, request_catalog_list(), false)
        .await
        .unwrap();

        let LogicalPlan::Extension(extension) = &decoded else {
            panic!("Expect a UnionDistinctOn plan, got: {decoded}");
        };
        let union = extension
            .node
            .as_any()
            .downcast_ref::<UnionDistinctOn>()
            .expect("Expect a UnionDistinctOn plan node");
        assert_eq!(union.inputs()[0].to_string(), left.to_string());
        assert_eq!(union.inputs()[1].to_string(), right.to_string());
    }

    /// `MergeScan` inside a subquery still decodes through the wrapper consumer.
    ///
    /// Correlated outer references cannot be covered here: the in-repo Substrait producer
    /// rejects `Expr::OuterReferenceColumn`, so no supported helper can build such a plan.
    #[tokio::test]
    async fn test_serializer_decode_merge_scan_inside_subquery() {
        let inner = merge_scan(numbers_scan(), false);
        let payload = LogicalPlanBuilder::from(numbers_scan())
            .filter(Expr::InSubquery(InSubquery::new(
                Box::new(col("number")),
                Subquery {
                    subquery: Arc::new(inner.clone()),
                    outer_ref_columns: vec![],
                    spans: Default::default(),
                },
                false,
            )))
            .unwrap()
            .build()
            .unwrap();
        let plan = merge_scan(payload.clone(), false);
        let bytes = encode_plan(&plan);

        let decoded = plan_decoder(
            QueryEngineFactory::new(
                numbers_catalog_manager(),
                None,
                None,
                None,
                None,
                false,
                QueryOptions::default(),
            )
            .query_engine()
            .as_ref(),
        )
        .decode(bytes, request_catalog_list(), false)
        .await
        .unwrap();

        assert_eq!(decoded.to_string().matches("MergeScan [").count(), 2);
        assert!(
            decoded.to_string().contains("IN (<subquery>)"),
            "expect the decoded subquery filter, got: {decoded}"
        );
    }

    /// Recursive payload decoding must restore ordered state aggregates, including their schema.
    #[tokio::test]
    async fn test_serializer_decode_payload_keeps_state_udaf_ordering() {
        let last_value = (*datafusion::functions_aggregate::first_last::last_value_udaf()).clone();
        let state_udaf = AggregateUDF::new_from_impl(StateWrapper::new(last_value).unwrap());
        let aggr_expr = Expr::AggregateFunction(AggregateFunction::new_udf(
            Arc::new(state_udaf),
            vec![col("number")],
            false,
            None,
            vec![Sort::new(col("number"), true, true)],
            None,
        ));
        let payload = LogicalPlanBuilder::from(numbers_scan())
            .aggregate(Vec::<Expr>::new(), vec![aggr_expr])
            .unwrap()
            .build()
            .unwrap();
        let bytes = encode_plan(&payload);
        let encoded = Plan::decode(bytes.clone()).unwrap();
        let extensions = Extensions::try_from(&encoded.extensions).unwrap();
        let catalog_manager = numbers_catalog_manager();
        let engine = QueryEngineFactory::new(
            catalog_manager.clone(),
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let mut state = SessionStateBuilder::new_from_existing(
            engine
                .engine_context(QueryContext::arc())
                .unwrap()
                .state()
                .clone(),
        )
        .with_serializer_registry(Arc::new(DefaultSerializer))
        .build();
        register_greptime_functions(&mut state, &QueryContext::arc()).unwrap();
        let consumer = MergeScanSubstraitConsumer {
            inner: DefaultSubstraitConsumer::new(&extensions, &state),
            session_state: &state,
            catalog_manager: Some(catalog_manager),
            payload: false,
        };
        let decoded = consumer.decode_payload(bytes.to_vec()).await.unwrap();

        let fixed_payload = FixStateUdafOrderingAnalyzer {}
            .analyze(payload.clone(), &Default::default())
            .unwrap();
        assert_ne!(
            fixed_payload.schema().as_arrow(),
            payload.schema().as_arrow()
        );
        assert_eq!(
            decoded.schema().as_arrow(),
            fixed_payload.schema().as_arrow()
        );
        let LogicalPlan::Aggregate(aggregate) = &decoded else {
            panic!("Expected an aggregate payload, got: {decoded}");
        };
        let Expr::AggregateFunction(function) = &aggregate.aggr_expr[0] else {
            panic!("Expected a state aggregate, got: {:?}", aggregate.aggr_expr);
        };
        assert!(function.func.inner().is::<StateWrapper>());
        assert_eq!(function.params.order_by.len(), 1);
        let ArrowDataType::Struct(fields) = decoded.schema().field(0).data_type() else {
            panic!("Expected the ordered aggregate state type");
        };
        assert_eq!(fields.len(), 3);
        assert_eq!(fields[1].name(), "number");
        assert!(fields[1].is_nullable());
    }

    /// A shared raw source arrives without names: the scan's own constraint states which logical
    /// tables it reads, so the decoder names them from the catalog that owns them.
    #[tokio::test]
    async fn test_serializer_binds_the_logical_tables_a_scan_names() {
        let manager = catalog::memory::new_memory_catalog_manager().unwrap();
        let schema = register_shared_metric_tables(&manager);
        let query_ctx = QueryContext::arc();
        let engine = QueryEngineFactory::new(
            manager.clone(),
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        // A region reads the merge scan's input, not the wrapper the frontend plans above it.
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(shared_raw_source(&schema, &[1025, 4096], bare_scan_table())),
        });

        let decoded = region_plan_decoder(engine.as_ref(), &query_ctx)
            .decode(
                encode_plan(&plan),
                Arc::new(RegionCatalogList::new_with_query_ctx(
                    manager,
                    query_ctx.clone(),
                )),
                false,
            )
            .await
            .expect("the region resolves the tables its scan names");

        let decoded_source = first_raw_source(&decoded);
        let source = decoded_source
            .as_any()
            .downcast_ref::<RawSeriesSource>()
            .expect("the region plan holds a raw series source");
        assert!(!source.names_from_scan());
        assert_eq!(
            &[(1025, Arc::from("cpu_a")), (4096, Arc::from("cpu_b"))],
            source.bindings()
        );
        // The names came from the child plan the source carried, not from a copy of the ids.
        assert_eq!(vec![1025, 4096], source.scanned_tables().unwrap().1);
        let inputs = UserDefinedLogicalNode::inputs(source);
        let [child] = inputs.as_slice() else {
            panic!("the source reads one scan: {decoded}");
        };
        let LogicalPlan::TableScan(scan) = *child else {
            panic!("the source reads its scan: {child}");
        };
        assert_eq!(PHYSICAL_METRIC_TABLE, scan.table_name.table());
        assert_eq!(None, scan.table_name.catalog());
    }

    /// An id the catalog cannot answer as that physical table's logical table leaves the source
    /// unnamed, which fails rather than running on a name nobody resolved.
    #[tokio::test]
    async fn test_serializer_refuses_a_scan_naming_another_table() {
        let manager = catalog::memory::new_memory_catalog_manager().unwrap();
        let schema = register_shared_metric_tables(&manager);
        // Table 4097 belongs to another physical table, so the scan that names it contradicts the
        // catalog.
        register_metric_table(
            &manager,
            DEFAULT_SCHEMA_NAME,
            4097,
            "cpu_c",
            Some("other_physical"),
        );
        let query_ctx = QueryContext::arc();
        let engine = QueryEngineFactory::new(
            manager.clone(),
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let decoder = region_plan_decoder(engine.as_ref(), &query_ctx);
        let catalog_list: Arc<dyn CatalogProviderList> = Arc::new(
            RegionCatalogList::new_with_query_ctx(manager.clone(), query_ctx.clone()),
        );
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(shared_raw_source(&schema, &[4097], bare_scan_table())),
        });

        let error = decoder
            .decode(encode_plan(&plan), Arc::clone(&catalog_list), false)
            .await
            .expect_err("4097 is not a table of the scanned physical table");
        assert!(
            format!("{error:?}").contains("is not the table"),
            "{error:?}"
        );

        // A scan of the same table name in another schema reads another table's series, so the ids
        // the plan states do not name it there.
        manager
            .register_schema_sync(catalog::RegisterSchemaRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: "other_schema".to_string(),
            })
            .unwrap();
        register_metric_table(&manager, "other_schema", 1024, PHYSICAL_METRIC_TABLE, None);
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(shared_raw_source(
                &schema,
                &[1025],
                TableReference::partial("other_schema", PHYSICAL_METRIC_TABLE),
            )),
        });
        let error = decoder
            .decode(encode_plan(&plan), Arc::clone(&catalog_list), false)
            .await
            .expect_err("table 1025 is not a table of the other schema");
        assert!(
            format!("{error:?}").contains("is not the table"),
            "{error:?}"
        );

        // An id no table has is refused the same way.
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(shared_raw_source(&schema, &[70_001], bare_scan_table())),
        });
        let error = decoder
            .decode(encode_plan(&plan), catalog_list, false)
            .await
            .expect_err("no table 70001");
        assert!(
            format!("{error:?}").contains("which this catalog does not have"),
            "{error:?}"
        );
    }

    const PHYSICAL_METRIC_TABLE: &str = "physical_metric_table";

    /// The bare name a planner writes for the scanned physical table, which the request's own
    /// namespace resolves.
    fn bare_scan_table() -> TableReference {
        TableReference::bare(PHYSICAL_METRIC_TABLE)
    }

    /// One physical metric table and the two logical tables the shared scans below name.
    fn register_shared_metric_tables(manager: &MemoryCatalogManager) -> SchemaRef {
        let schema = register_metric_table(
            manager,
            DEFAULT_SCHEMA_NAME,
            1024,
            PHYSICAL_METRIC_TABLE,
            None,
        );
        register_metric_table(
            manager,
            DEFAULT_SCHEMA_NAME,
            1025,
            "cpu_a",
            Some(PHYSICAL_METRIC_TABLE),
        );
        register_metric_table(
            manager,
            DEFAULT_SCHEMA_NAME,
            4096,
            "cpu_b",
            Some(PHYSICAL_METRIC_TABLE),
        );
        schema
    }

    /// Registers a metric-engine table and returns the schema of the scan that reads it: the
    /// physical table when `physical` is `None`, one of its logical tables otherwise.
    fn register_metric_table(
        manager: &MemoryCatalogManager,
        in_schema: &str,
        table_id: TableId,
        name: &str,
        physical: Option<&str>,
    ) -> SchemaRef {
        let schema = Arc::new(datatypes::schema::Schema::new(vec![
            datatypes::schema::ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            datatypes::schema::ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            datatypes::schema::ColumnSchema::new(
                "value",
                ConcreteDataType::float64_datatype(),
                true,
            ),
        ]));
        let mut options = table::requests::TableOptions::default();
        match physical {
            Some(physical) => {
                options
                    .extra_options
                    .insert(LOGICAL_TABLE_METADATA_KEY.to_string(), physical.to_string());
            }
            None => {
                options
                    .extra_options
                    .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new());
            }
        }
        let meta = table::metadata::TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![0])
            .value_indices(vec![2])
            .engine(METRIC_ENGINE_NAME.to_string())
            .options(options)
            .next_column_id(1024)
            .build()
            .unwrap();
        let info = table::metadata::TableInfoBuilder::default()
            .table_id(table_id)
            .name(name.to_string())
            .catalog_name(DEFAULT_CATALOG_NAME)
            .schema_name(in_schema)
            .meta(meta)
            .build()
            .unwrap();
        let arrow = info.meta.schema.arrow_schema().clone();
        assert!(
            manager
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: in_schema.to_string(),
                    table_name: name.to_string(),
                    table_id,
                    table: table::test_util::EmptyTable::from_table_info(&info),
                })
                .unwrap()
        );
        arrow
    }

    /// The region half of a shared selector, as the frontend encodes it: a source that names each
    /// chunk after the logical table its `__table_id` selects, over the scan of `table` whose
    /// constraint states those ids.
    fn shared_raw_source(
        schema: &SchemaRef,
        ids: &[u32],
        table: TableReference,
    ) -> RawSeriesSource {
        let scan = LogicalPlanBuilder::scan_with_filters(
            table,
            Arc::new(LogicalTableSource::new(Arc::clone(schema))),
            None,
            vec![
                col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                    .in_list(ids.iter().map(|id| lit(*id)).collect(), false),
            ],
        )
        .unwrap()
        .build()
        .unwrap();
        RawSeriesSource::try_new(
            Arc::from("cpu_a"),
            vec!["host".to_string(), "__name__".to_string()],
            vec!["value".to_string()],
            scan,
        )
        .unwrap()
        .with_names_from_scan()
    }

    /// The one raw source a decoded region plan holds.
    fn first_raw_source(plan: &LogicalPlan) -> Arc<dyn UserDefinedLogicalNode> {
        let mut found = None;
        // Visiting a logical plan has no fallible step of its own.
        let _ = plan.apply(|node| {
            if let LogicalPlan::Extension(extension) = node
                && extension.node.as_any().is::<RawSeriesSource>()
            {
                found = Some(Arc::clone(&extension.node));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        found.expect("the region plan holds a raw series source")
    }

    /// Type variation extensions keep being rejected while decoding.
    #[tokio::test]
    async fn test_serializer_decode_rejects_type_variations() {
        use substrait::substrait_proto_df::proto::extensions::SimpleExtensionDeclaration;
        use substrait::substrait_proto_df::proto::extensions::simple_extension_declaration::{
            ExtensionTypeVariation, MappingType,
        };

        let engine = QueryEngineFactory::new(
            numbers_catalog_manager(),
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let encoded = encode_plan(&merge_scan(numbers_scan(), false));
        let mut substrait_plan = Plan::decode(encoded).unwrap();
        substrait_plan.extensions.push(SimpleExtensionDeclaration {
            mapping_type: Some(MappingType::ExtensionTypeVariation(
                ExtensionTypeVariation {
                    extension_urn_reference: u32::MAX,
                    type_variation_anchor: 1,
                    name: "u!variation".to_string(),
                },
            )),
        });
        let bytes = Bytes::from(substrait_plan.encode_to_vec());

        let err = plan_decoder(engine.as_ref())
            .decode(bytes, request_catalog_list(), false)
            .await
            .unwrap_err();

        let err = format!("{err:?}");
        assert!(
            err.contains("Type variation extensions are not supported"),
            "unexpected error: {err}"
        );
    }
}
