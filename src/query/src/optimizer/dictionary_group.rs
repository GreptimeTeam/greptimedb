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

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    Array, AsArray, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringViewArray,
};
use arrow::compute::{cast, take};
use arrow::datatypes::Int32Type;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_stream::try_stream;
use common_function::scalars::json::json_get::{JsonGetWithType, json_object_path};
use common_query::stream::StreamScanAdapter;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions_aggregate::count::Count;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::execution_plan::EmissionType;
use datafusion::physical_plan::metrics::{
    ExecutionPlanMetricsSet, Metric, MetricBuilder, MetricType, MetricsSet,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties, ReplaceChildrenOptions, apply_expression_roots,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::utils::memory::get_record_batch_memory_size;
use datafusion_common::{Result, ScalarValue, internal_datafusion_err, internal_err};
use datafusion_physical_expr::expressions::{Column as PhysicalColumn, Literal};
use datafusion_physical_expr::{EquivalenceProperties, PhysicalExpr, ScalarFunctionExpr};
use datatypes::extension::json::is_json2_extension_type;
use datatypes::schema::STRING_DICTIONARY_TYPE;
use futures::stream::BoxStream;
use futures::{SinkExt, StreamExt, TryStreamExt};
use store_api::region_engine::DictionaryCountBatch;
use table::table::scan::RegionScanExec;

/// Group on dictionary keys and restore the original string type at the aggregate output.
#[derive(Debug)]
pub(crate) struct DictionaryGroupPhysicalRule;

impl PhysicalOptimizerRule for DictionaryGroupPhysicalRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(plan.transform_up(specialize_dictionary_aggregate)?.data)
    }

    fn name(&self) -> &str {
        "DictionaryGroupPhysicalRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn specialize_dictionary_aggregate(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(agg) = plan.downcast_ref::<AggregateExec>() else {
        return Ok(Transformed::no(plan));
    };
    let Some((function, name)) = string_group(agg) else {
        return Ok(Transformed::no(plan));
    };
    let [arg] = function.args() else {
        return Ok(Transformed::no(plan));
    };
    // Keep the original partial aggregate for tag batches the reader cannot count.
    if let Some(key) = tag_count_key(agg, arg)
        && can_count_rows(agg)?
    {
        let exec = PositionCountExec::new(agg.input().clone(), key, agg.schema(), Some(plan));
        return Ok(Transformed::yes(Arc::new(exec)));
    }
    let Some(key) = dictionary_key(arg, &agg.input().schema())? else {
        return Ok(Transformed::no(plan));
    };
    // Position counts need a final aggregate to merge equal keys across batches.
    if agg.mode() == &AggregateMode::Partial && can_count_rows(agg)? {
        let exec = PositionCountExec::new(agg.input().clone(), key, agg.schema(), None);
        return Ok(Transformed::yes(Arc::new(exec)));
    }
    let grouped = AggregateExec::try_new(
        *agg.mode(),
        PhysicalGroupBy::new_single(vec![(key.expr, name.to_owned())]),
        agg.aggr_expr().to_vec(),
        agg.filter_expr().to_vec(),
        agg.input().clone(),
        agg.input().schema(),
    )?
    .with_limit_options(agg.limit_options());
    Ok(Transformed::yes(Arc::new(restore_string_group(
        grouped,
        &agg.schema(),
        function,
    )?)))
}

fn tag_count_key(agg: &AggregateExec, expr: &Arc<dyn PhysicalExpr>) -> Option<DictionaryKey> {
    if agg.mode() != &AggregateMode::Partial || agg.limit_options().is_some() {
        return None;
    }
    let column = expr.downcast_ref::<PhysicalColumn>()?;
    let scan = agg.input().downcast_ref::<RegionScanExec>()?;
    let schema = scan.schema();
    let field = schema.fields().get(column.index())?;
    if !matches!(field.data_type(), DataType::Dictionary(key, value)
        if **key == DataType::UInt32 && **value == DataType::Utf8)
        || !scan.can_count_tag(field.name())
    {
        return None;
    }
    Some(DictionaryKey {
        expr: expr.clone(),
        path: Arc::from([field.name().clone()]),
    })
}

fn string_group(agg: &AggregateExec) -> Option<(&ScalarFunctionExpr, &str)> {
    if !matches!(agg.mode(), AggregateMode::Partial | AggregateMode::Single)
        || agg.input().boundedness().is_unbounded()
        || (agg.limit_options().is_some() && !agg.is_unordered_unfiltered_group_by_distinct())
        || !agg.group_expr().is_single()
    {
        return None;
    }
    let [(expr, name)] = agg.group_expr().expr() else {
        return None;
    };
    let marker = expr.downcast_ref::<ScalarFunctionExpr>()?;
    if marker.name() != "to_low_cardinality" {
        return None;
    }
    Some((marker, name))
}

fn dictionary_result(function: &ScalarFunctionExpr) -> Arc<dyn PhysicalExpr> {
    Arc::new(ScalarFunctionExpr::new(
        function.name(),
        Arc::new(function.fun().clone()),
        function.args().to_vec(),
        Arc::new(Field::new(
            function.name(),
            STRING_DICTIONARY_TYPE.clone(),
            function.nullable(),
        )),
        Arc::new(function.config_options().clone()),
    ))
}

/// Keep the validated column path alongside its Arrow expression so a scanner
/// can count a string field or nested leaf without reinterpreting the expression.
#[derive(Debug, Clone)]
struct DictionaryKey {
    expr: Arc<dyn PhysicalExpr>,
    path: Arc<[String]>,
}

fn dictionary_key(arg: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Option<DictionaryKey>> {
    if let Some(column) = arg.downcast_ref::<PhysicalColumn>() {
        return Ok(
            (column.data_type(schema)? == *STRING_DICTIONARY_TYPE).then(|| DictionaryKey {
                expr: arg.clone(),
                path: Arc::from([schema.field(column.index()).name().clone()]),
            }),
        );
    }
    let Some(get) = arg.downcast_ref::<ScalarFunctionExpr>() else {
        return Ok(None);
    };
    dictionary_json_get(get, schema)
}

/// Only a direct JSON2 object path can return the scan's dictionary without encoding.
fn dictionary_json_get(get: &ScalarFunctionExpr, schema: &Schema) -> Result<Option<DictionaryKey>> {
    if get.name() != JsonGetWithType::NAME || get.return_type() != &DataType::Utf8View {
        return Ok(None);
    }
    let (root, path) = match get.args() {
        [root, path] => (root, path),
        [root, path, hint]
            if matches!(
                hint.downcast_ref::<Literal>().map(Literal::value),
                Some(ScalarValue::Utf8View(None))
            ) =>
        {
            (root, path)
        }
        _ => return Ok(None),
    };
    let Some(root) = root.downcast_ref::<PhysicalColumn>() else {
        return Ok(None);
    };
    let field = schema.field(root.index());
    let Some(path) = path
        .downcast_ref::<Literal>()
        .and_then(|p| p.value().try_as_str().flatten())
    else {
        return Ok(None);
    };
    if !is_json2_extension_type(field) {
        return Ok(None);
    }
    let Some(mut keys) = json_object_path(path)? else {
        return Ok(None);
    };
    let leaf = keys.iter().try_fold(field.data_type(), |ty, key| {
        let DataType::Struct(fields) = ty else {
            return None;
        };
        Some(fields.find(key)?.1.data_type())
    });
    if leaf != Some(&*STRING_DICTIONARY_TYPE) {
        return Ok(None);
    }
    keys.insert(0, field.name().clone());
    Ok(Some(DictionaryKey {
        expr: dictionary_result(get),
        path: keys.into(),
    }))
}

fn restore_string_group(
    grouped: AggregateExec,
    output_schema: &Schema,
    marker: &ScalarFunctionExpr,
) -> Result<ProjectionExec> {
    let columns = output_schema.fields().iter().enumerate().map(|(i, f)| {
        let column: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(f.name(), i));
        let expr = if i == 0 {
            Arc::new(ScalarFunctionExpr::new(
                marker.name(),
                Arc::new(marker.fun().clone()),
                vec![column],
                f.clone(),
                Arc::new(marker.config_options().clone()),
            ))
        } else {
            column
        };
        (expr, f.name().clone())
    });
    ProjectionExec::try_new(columns, Arc::new(grouped))
}

// Counting a non-null literal or column counts rows. Other expressions must
// still be evaluated, even when their result is non-nullable.
fn can_count_rows(agg: &AggregateExec) -> Result<bool> {
    let [expr] = agg.aggr_expr() else {
        return Ok(false);
    };
    if !expr.fun().inner().is::<Count>()
        || expr.is_distinct()
        || !expr.order_bys().is_empty()
        || agg.filter_expr().iter().any(Option::is_some)
        || agg.schema().fields().len() != 2
        || agg.schema().field(1).data_type() != &DataType::Int64
    {
        return Ok(false);
    }
    let args = expr.expressions();
    let [arg] = args.as_slice() else {
        return Ok(false);
    };
    if let Some(literal) = arg.downcast_ref::<Literal>() {
        return Ok(!literal.value().is_null());
    }
    Ok(arg.downcast_ref::<PhysicalColumn>().is_some() && !arg.nullable(&agg.input().schema())?)
}

#[derive(Debug)]
struct PositionCountExec {
    input: Arc<dyn ExecutionPlan>,
    key: DictionaryKey,
    tag_aggregate: Option<Arc<dyn ExecutionPlan>>,
    stream_metrics: ExecutionPlanMetricsSet,
    properties: Arc<PlanProperties>,
}

impl PositionCountExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        key: DictionaryKey,
        schema: SchemaRef,
        tag_aggregate: Option<Arc<dyn ExecutionPlan>>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Incremental,
            input.boundedness(),
        ));
        Self {
            input,
            key,
            tag_aggregate,
            stream_metrics: ExecutionPlanMetricsSet::new(),
            properties,
        }
    }
}

impl DisplayAs for PositionCountExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PositionCountExec: key={}", self.key.expr)
    }
}

impl ExecutionPlan for PositionCountExec {
    fn name(&self) -> &str {
        "PositionCountExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn metrics(&self) -> Option<MetricsSet> {
        // Direct fallback executes the original aggregate. Streamed partitions
        // execute independent aggregates with their own live counters.
        let mut metrics = self.tag_aggregate.as_ref()?.metrics()?;
        for metric in self.stream_metrics.clone_inner().iter() {
            metrics.push(metric.clone());
        }
        Some(metrics)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots([&self.key.expr], f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("Expected one position count input");
        };
        Ok(Arc::new(Self::new(
            input.clone(),
            self.key.clone(),
            self.schema(),
            self.tag_aggregate
                .as_ref()
                .map(|agg| {
                    agg.clone().replace_children(
                        children,
                        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                    )
                })
                .transpose()?,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let counts = self
            .input
            .downcast_ref::<RegionScanExec>()
            .and_then(|scan| {
                scan.scan_dictionary_counts(self.key.path.clone(), partition, &context)
            });
        let counts = counts.map(|stream| {
            stream
                .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))
                .boxed()
        });
        if let Some(agg) = &self.tag_aggregate {
            let Some(counts) = counts else {
                return agg.execute(partition, context);
            };
            return self.count_tags(partition, counts, agg.clone(), context);
        }
        let reservation = MemoryConsumer::new(format!("PositionCountExec[{partition}]"))
            .register(context.memory_pool());
        let input = match counts {
            Some(stream) => stream,
            None => self
                .input
                .execute(partition, context)?
                .map_ok(DictionaryCountBatch::Rows)
                .boxed(),
        };
        Ok(Self::count_stream(
            input,
            self.key.expr.clone(),
            self.schema(),
            reservation,
        ))
    }
}

impl PositionCountExec {
    // A tag dictionary can be as wide as the batch. Let DataFusion handle decoded
    // rows, including its adaptive partial-aggregation bypass. Already counted
    // groups have the same partial schema and go straight to the final aggregate.
    fn count_tags(
        &self,
        partition: usize,
        mut input: BoxStream<'static, Result<DictionaryCountBatch>>,
        aggregate: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // Poll both outputs in the same task. A bounded channel keeps only one
        // counted group pending while the aggregate pulls rows from the scan.
        let (mut tx, counts) = futures::channel::mpsc::channel(0);
        let schema = self.schema();
        let metrics = self.stream_metrics.clone();
        // Rows-only partitions already have the aggregate's compute timer.
        let count_time = LazyLock::new(move || {
            MetricBuilder::new(&metrics)
                .with_type(MetricType::Summary)
                .elapsed_compute(partition)
        });
        let rows = try_stream! {
            while let Some(item) = input.try_next().await? {
                match item {
                    DictionaryCountBatch::Rows(batch) => yield batch,
                    DictionaryCountBatch::Counts(groups) => {
                        let batch = {
                            let _timer = count_time.timer();
                            count_batch(&schema, groups.iter().map(|(k, n)| (k.as_deref(), *n)))?
                        };
                        if tx.send(Ok(batch)).await.is_err() {
                            break;
                        }
                    }
                }
            }
        };
        let rows = RecordBatchStreamAdapter::new(self.input.schema(), rows);
        let rows = common_recordbatch::adapter::RecordBatchStreamAdapter::try_new(Box::pin(rows))
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        let scan = Arc::new(StreamScanAdapter::new(Box::pin(rows)));
        let aggregate = aggregate.replace_children(
            vec![scan],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let partial = aggregate.execute(0, context)?;
        if let Some(metrics) = aggregate.metrics() {
            self.register_aggregate_metrics(partition, metrics);
        }
        // DataFusion already records the partial aggregate's output.
        let rows = MetricBuilder::new(&self.stream_metrics)
            .with_type(MetricType::Summary)
            .output_rows(partition);
        let bytes = MetricBuilder::new(&self.stream_metrics)
            .with_type(MetricType::Summary)
            .output_bytes(partition);
        let batches = MetricBuilder::new(&self.stream_metrics).output_batches(partition);
        let counts = counts.inspect_ok(move |batch| {
            rows.add(batch.num_rows());
            bytes.add(get_record_batch_memory_size(batch));
            batches.add(1);
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            futures::stream::select(counts, partial),
        )))
    }

    // The stream adapter has only partition 0. Attribute its live metrics to the scan partition.
    fn register_aggregate_metrics(&self, partition: usize, metrics: MetricsSet) {
        for metric in metrics.iter() {
            let mut mapped = Metric::new_with_labels(
                metric.value().clone(),
                metric.partition().map(|_| partition),
                metric.labels().to_vec(),
            )
            .with_type(metric.metric_type());
            if let Some(category) = metric.metric_category() {
                mapped = mapped.with_category(category);
            }
            self.stream_metrics.register(Arc::new(mapped));
        }
    }

    fn count_stream(
        mut input: BoxStream<'static, Result<DictionaryCountBatch>>,
        key: Arc<dyn PhysicalExpr>,
        schema: SchemaRef,
        reservation: MemoryReservation,
    ) -> SendableRecordBatchStream {
        let output_schema = schema.clone();
        let stream = try_stream! {
            let mut totals = Totals::new();
            while let Some(item) = input.try_next().await? {
                match item {
                    DictionaryCountBatch::Rows(batch) => {
                        let array = key.evaluate(&batch)?.into_array(batch.num_rows())?;
                        let dict = array.as_dictionary_opt::<Int32Type>()
                            .ok_or_else(|| internal_datafusion_err!("Expected Int32 dictionary"))?;
                        if !reserve_counts(dict, &totals, &reservation) {
                            if !totals.is_empty() {
                                yield emit_counts(&schema, &mut totals)?;
                                reservation.free();
                            }
                            for partial in batch_counts(&schema, dict) {
                                yield partial?;
                            }
                            continue;
                        }
                        add_positions(dict, &mut totals);
                    }
                    DictionaryCountBatch::Counts(counts) => {
                        let bytes = counts.iter().filter_map(|(key, _)| key.as_ref()).map(String::len).sum();
                        if !reserve_groups(counts.len(), bytes, &totals, &reservation) {
                            // Make room for later batches to aggregate locally.
                            if !totals.is_empty() {
                                yield emit_counts(&schema, &mut totals)?;
                                reservation.free();
                            }
                            yield count_batch(&schema, counts.iter().map(|(k, n)| (k.as_deref(), *n)))?;
                            continue;
                        }
                        for (key, count) in counts {
                            *totals.entry(key).or_default() += count;
                        }
                    }
                }
                if totals.len() >= MAX_GROUPS {
                    yield emit_counts(&schema, &mut totals)?;
                    reservation.free();
                }
            }
            if !totals.is_empty() {
                yield emit_counts(&schema, &mut totals)?;
            }
        };
        Box::pin(RecordBatchStreamAdapter::new(output_schema, stream))
    }
}

type Totals = BTreeMap<Option<String>, i64>;

const MAX_GROUPS: usize = 1024;
const MAX_KEY_BYTES: usize = 256 * 1024;

fn reserve_counts(
    dict: &DictionaryArray<Int32Type>,
    totals: &Totals,
    pool: &MemoryReservation,
) -> bool {
    let values = dict.values().as_string::<i32>();
    if values.len() > MAX_GROUPS {
        return false;
    }
    reserve_groups(values.len() + 1, values.value_data().len(), totals, pool)
}

// Allow for both the live tree and the output arrays.
fn reserve_groups(
    slots: usize,
    incoming_bytes: usize,
    totals: &Totals,
    pool: &MemoryReservation,
) -> bool {
    let key_bytes = totals.keys().flatten().map(String::len).sum::<usize>() + incoming_bytes;
    if key_bytes > MAX_KEY_BYTES {
        return false;
    }
    let bytes = 2 * key_bytes + 128 * (totals.len() + slots) + slots * size_of::<i64>();
    pool.size() >= bytes || pool.try_resize(bytes).is_ok()
}

// Keep only referenced positions and bound scratch space even for wide dictionaries.
// The final aggregate merges equal values across positions and chunks.
fn batch_counts(
    schema: &SchemaRef,
    dict: &DictionaryArray<Int32Type>,
) -> impl Iterator<Item = Result<RecordBatch>> {
    let mut keys = dict.keys().iter();
    std::iter::from_fn(move || {
        let mut counts = BTreeMap::new();
        for key in keys.by_ref() {
            *counts.entry(key).or_insert(0i64) += 1;
            if counts.len() == MAX_GROUPS {
                break;
            }
        }
        (!counts.is_empty()).then_some(counts)
    })
    .map(|counts| {
        let positions = Int32Array::from_iter(counts.keys().copied());
        let names = take(dict.values(), &positions, None)?;
        let counts = Int64Array::from_iter_values(counts.into_values());
        Ok(RecordBatch::try_new(
            schema.clone(),
            vec![cast(&names, schema.field(0).data_type())?, Arc::new(counts)],
        )?)
    })
}

fn add_positions(dict: &DictionaryArray<Int32Type>, totals: &mut Totals) {
    let values = dict.values().as_string::<i32>();
    let keys = dict.keys();
    let mut counts = vec![0i64; values.len() + 1];
    // Null slots may hold arbitrary indices. Count them once and keep the
    // inner loop over contiguous runs of valid keys free of null checks.
    counts[values.len()] = keys.null_count() as i64;
    let mut count = |run: &[i32]| {
        for &key in run {
            counts[key as usize] += 1;
        }
    };
    if let Some(nulls) = keys.nulls() {
        for (start, end) in nulls.valid_slices() {
            count(&keys.values()[start..end]);
        }
    } else {
        count(keys.values());
    }
    // Key indices are batch-local. Merge by value, including null values and null keys.
    for (i, n) in counts.into_iter().enumerate().filter(|(_, n)| *n > 0) {
        let name = (i < values.len() && values.is_valid(i)).then(|| values.value(i).to_owned());
        *totals.entry(name).or_default() += n;
    }
}

fn emit_counts(schema: &SchemaRef, totals: &mut Totals) -> Result<RecordBatch> {
    let batch = count_batch(
        schema,
        totals.iter().map(|(key, count)| (key.as_deref(), *count)),
    )?;
    totals.clear();
    Ok(batch)
}

fn count_batch<'a>(
    schema: &SchemaRef,
    entries: impl Iterator<Item = (Option<&'a str>, i64)> + Clone,
) -> Result<RecordBatch> {
    let names = StringViewArray::from_iter(entries.clone().map(|(key, _)| key));
    let counts = Int64Array::from_iter_values(entries.map(|(_, count)| count));
    Ok(RecordBatch::try_new(
        schema.clone(),
        vec![cast(&names, schema.field(0).data_type())?, Arc::new(counts)],
    )?)
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::Int64Type;
    use common_function::function_registry::FUNCTION_REGISTRY;
    use datafusion::datasource::MemTable;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::physical_expr::expressions::lit;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::metrics::MetricValue;
    use datafusion::physical_plan::streaming::StreamingTableExec;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_expr::ScalarUDF;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;

    use super::*;

    fn output_schema(key_type: DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("key", key_type, true),
            Field::new("count", DataType::Int64, false),
        ]))
    }

    fn low_cardinality_udf() -> Result<ScalarUDF> {
        Ok(FUNCTION_REGISTRY
            .get_function("to_low_cardinality")
            .ok_or_else(|| internal_datafusion_err!("missing to_low_cardinality"))?
            .provide(Default::default()))
    }

    fn dictionary_batch(keys: Vec<i32>, values: Vec<&str>) -> Result<RecordBatch> {
        let ts = Int64Array::from_iter_values(0..keys.len() as i64);
        let dict =
            DictionaryArray::try_new(Int32Array::from(keys), Arc::new(StringArray::from(values)))?;
        Ok(RecordBatch::try_from_iter(vec![
            ("host", Arc::new(dict) as ArrayRef),
            ("ts", Arc::new(ts)),
        ])?)
    }

    fn tag_count_exec() -> Result<(PositionCountExec, RecordBatch)> {
        let host = DictionaryArray::<arrow::datatypes::UInt32Type>::from_iter([
            Some("a"),
            Some("b"),
            None,
            Some("a"),
        ]);
        let batch = RecordBatch::try_from_iter([("host", Arc::new(host) as ArrayRef)])?;
        let schema = batch.schema();
        let input = MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()], vec![batch.clone()]],
            schema.clone(),
            None,
        )?;
        let key = DictionaryKey {
            expr: Arc::new(PhysicalColumn::new("host", 0)),
            path: Arc::from(["host".to_string()]),
        };
        let marker = ScalarFunctionExpr::try_new(
            Arc::new(low_cardinality_udf()?),
            vec![key.expr.clone()],
            &schema,
            Arc::default(),
        )?;
        let count = AggregateExprBuilder::new(count_udaf(), vec![lit(1_i64)])
            .schema(schema.clone())
            .alias("n")
            .build()?;
        let agg = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(Arc::new(marker), "k".into())]),
            vec![Arc::new(count)],
            vec![None],
            input.clone(),
            schema,
        )?);
        Ok((
            PositionCountExec::new(input, key, agg.schema(), Some(agg)),
            batch,
        ))
    }

    #[tokio::test]
    async fn test_tag_count_fallback_metrics() -> Result<()> {
        let (exec, batch) = tag_count_exec()?;
        let ctx = SessionContext::new();
        // The memory source takes the direct fallback. The second partition
        // models a scanner that returns only decoded rows.
        let direct = exec.execute(0, ctx.task_ctx())?;
        let rows = futures::stream::iter([Ok(DictionaryCountBatch::Rows(batch))]).boxed();
        let streamed =
            exec.count_tags(1, rows, exec.tag_aggregate.clone().unwrap(), ctx.task_ctx())?;
        direct.try_collect::<Vec<_>>().await?;
        streamed.try_collect::<Vec<_>>().await?;
        let metrics = exec.metrics().unwrap();
        assert_eq!(metrics.output_rows(), Some(6));
        let mut partitions = metrics
            .iter()
            .filter_map(|m| {
                if let MetricValue::ElapsedCompute(time) = m.value() {
                    assert!(time.value() > 0);
                    return m.partition();
                }
                None
            })
            .collect::<Vec<_>>();
        partitions.sort_unstable();
        assert_eq!(partitions, [0, 1]);
        Ok(())
    }

    #[tokio::test]
    async fn test_tag_counts_around_decoded_rows() -> Result<()> {
        let (exec, batch) = tag_count_exec()?;
        let input = futures::stream::iter([
            Ok(DictionaryCountBatch::Counts(vec![
                (Some("a".into()), 3),
                (None, 2),
            ])),
            Ok(DictionaryCountBatch::Rows(batch)),
            Ok(DictionaryCountBatch::Counts(vec![
                (Some("a".into()), 5),
                (None, 4),
            ])),
        ]);
        let stream = exec.count_tags(
            0,
            input.boxed(),
            exec.tag_aggregate.clone().unwrap(),
            SessionContext::new().task_ctx(),
        )?;
        let batches = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            stream.try_collect::<Vec<_>>(),
        )
        .await
        .unwrap()?;
        let metrics = exec.metrics().unwrap();
        assert_eq!(metrics.output_rows(), Some(7));
        // Both the partial aggregate and the conversion of counted groups did work.
        let timers = metrics
            .iter()
            .filter(|m| matches!(m.value(), MetricValue::ElapsedCompute(time) if time.value() > 0));
        assert_eq!(timers.count(), 2);
        assert_eq!(
            metrics
                .sum(|m| matches!(m.value(), MetricValue::OutputBatches(_)))
                .unwrap()
                .as_usize(),
            batches.len()
        );
        assert_eq!(
            metrics
                .sum(|m| matches!(m.value(), MetricValue::OutputBytes(_)))
                .unwrap()
                .as_usize(),
            batches
                .iter()
                .map(get_record_batch_memory_size)
                .sum::<usize>()
        );
        let mut totals = Totals::new();
        for batch in batches {
            let keys = batch.column(0).as_string_view();
            let counts = batch.column(1).as_primitive::<Int64Type>();
            for (key, n) in keys.iter().zip(counts.values()) {
                *totals.entry(key.map(str::to_owned)).or_default() += n;
            }
        }
        assert_eq!(
            totals,
            Totals::from([(Some("a".into()), 10), (Some("b".into()), 1), (None, 7)])
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_skipped_partial_dictionary_group() -> Result<()> {
        let mut config = SessionConfig::new().with_target_partitions(2);
        config
            .options_mut()
            .execution
            .skip_partial_aggregation_probe_rows_threshold = 2;
        let ctx = SessionContext::new_with_config(config);
        ctx.register_udf(low_cardinality_udf()?);

        // Distinct keys trigger the skip probe before the repeated key arrives.
        let prefix = dictionary_batch(vec![0, 1], vec!["a", "b"])?;
        let value = "x".repeat(300 * 1024);
        let tail = dictionary_batch(vec![0; 8192], vec![&value])?;
        let table = MemTable::try_new(prefix.schema(), vec![vec![prefix, tail], vec![]])?;
        ctx.register_table("t", Arc::new(table))?;
        let plan = ctx
            .sql("SELECT to_low_cardinality(host) AS k, MAX(ts) AS n FROM t GROUP BY k ORDER BY n DESC")
            .await?
            .create_physical_plan()
            .await?;
        let plan = DictionaryGroupPhysicalRule.optimize(plan, &ConfigOptions::default())?;
        let batches = collect(plan.clone(), ctx.task_ctx()).await?;
        assert!(plan.exists(|node| {
            Ok(node
                .metrics()
                .and_then(|m| m.sum_by_name("skipped_aggregation_rows"))
                .is_some_and(|n| n.as_usize() == 8192))
        })?);
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert_eq!(batches[0].column(0).as_string_view().value(0), value);
        assert_eq!(
            batches[0].column(1).as_primitive::<Int64Type>().value(0),
            8191
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_dictionary_count_literals() -> Result<()> {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
        ctx.register_udf(low_cardinality_udf()?);
        let batch = dictionary_batch(vec![0, 0, 0], vec!["a"])?;
        let table = MemTable::try_new(batch.schema(), vec![vec![batch], vec![]])?;
        ctx.register_table("t", Arc::new(table))?;
        for (arg, expected) in [("*", 3), ("2", 3), ("NULL", 0)] {
            let plan = ctx
                .sql(&format!(
                    "SELECT to_low_cardinality(host) AS k, count({arg}) FROM t GROUP BY k"
                ))
                .await?
                .create_physical_plan()
                .await?;
            let plan = DictionaryGroupPhysicalRule.optimize(plan, &ConfigOptions::default())?;
            assert_eq!(
                plan.exists(|node| Ok(node.is::<PositionCountExec>()))?,
                expected != 0
            );
            let batches = collect(plan, ctx.task_ctx()).await?;
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            assert_eq!(
                batches[0].column(1).as_primitive::<Int64Type>().value(0),
                expected
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_single_dictionary_group() -> Result<()> {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        ctx.register_udf(low_cardinality_udf()?);

        let value = "x".repeat(300 * 1024);
        ctx.register_batch("t", dictionary_batch(vec![0; 8192], vec![&value])?)?;
        for (sql, limit) in [
            (
                "SELECT to_low_cardinality(host) AS k, count(ts) FROM t GROUP BY k",
                None,
            ),
            (
                "SELECT to_low_cardinality(host) AS k FROM t GROUP BY k LIMIT 1",
                Some(1),
            ),
        ] {
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            let plan = DictionaryGroupPhysicalRule.optimize(plan, &ConfigOptions::default())?;
            assert!(plan.exists(|node| {
                Ok(node.downcast_ref::<AggregateExec>().is_some_and(|agg| {
                    agg.mode() == &AggregateMode::Single
                        && agg.limit_options().map(|opts| opts.limit) == limit
                        && agg.schema().field(0).data_type() == &*STRING_DICTIONARY_TYPE
                }))
            })?);
            let batches = collect(plan, ctx.task_ctx()).await?;
            assert_eq!(batches.len(), 1);
            let result = &batches[0];
            assert_eq!(result.num_rows(), 1);
            assert_eq!(result.column(0).as_string_view().value(0), value);
            if limit.is_none() {
                assert_eq!(result.column(1).as_ref(), &Int64Array::from(vec![8192]));
            }
        }
        Ok(())
    }

    #[test]
    fn test_dictionary_group_requires_bounded_input() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "key",
            STRING_DICTIONARY_TYPE.clone(),
            true,
        )]));
        let marker = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(low_cardinality_udf()?),
            vec![Arc::new(PhysicalColumn::new("key", 0))],
            &schema,
            Arc::default(),
        )?);
        for infinite in [false, true] {
            let input =
                StreamingTableExec::try_new(schema.clone(), vec![], None, None, infinite, None)?;
            let agg = AggregateExec::try_new(
                AggregateMode::Partial,
                PhysicalGroupBy::new_single(vec![(marker.clone(), "key".into())]),
                vec![],
                vec![],
                Arc::new(input),
                schema.clone(),
            )?;
            assert_eq!(string_group(&agg).is_some(), !infinite);
        }
        Ok(())
    }

    #[test]
    fn test_dictionary_positions_across_batches() -> Result<()> {
        let first = DictionaryArray::try_new(
            Int32Array::from(vec![Some(0), None, Some(1), Some(2), Some(3)]),
            Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some("b"),
                Some("a"),
                Some("unused"),
            ])),
        )?;
        let second = DictionaryArray::try_new(
            Int32Array::from(vec![0, 0, 1]),
            Arc::new(StringArray::from(vec!["b", "a"])),
        )?;
        let mut totals = Totals::new();
        add_positions(&first, &mut totals);
        add_positions(&second, &mut totals);
        assert_eq!(
            totals,
            Totals::from([(None, 2), (Some("a".into()), 3), (Some("b".into()), 3)])
        );
        let batch = emit_counts(&output_schema(DataType::Utf8View), &mut totals)?;
        assert!(totals.is_empty());
        assert_eq!(batch.num_rows(), 3);
        assert!(batch.column(0).is_null(0));
        Ok(())
    }

    #[test]
    fn test_sliced_dictionary_with_null_runs() -> Result<()> {
        let mut keys = vec![0; 150];
        let mut valid = vec![true; keys.len()];
        for i in [1, 64, 65, 130, 148] {
            keys[i] = -1;
            valid[i] = false;
        }
        let keys = Int32Array::new(keys.into(), Some(valid.into())).slice(1, 148);
        let dict = DictionaryArray::try_new(keys, Arc::new(StringArray::from(vec!["a"])))?;
        let mut totals = Totals::new();
        add_positions(&dict, &mut totals);
        assert_eq!(totals, Totals::from([(None, 5), (Some("a".into()), 143)]));
        Ok(())
    }

    #[test]
    fn test_long_dictionary_value_fallback() -> Result<()> {
        let value = "x".repeat(300 * 1024);
        let dict = DictionaryArray::try_new(
            Int32Array::from(vec![0; 8192]),
            Arc::new(StringArray::from(vec![value.as_str()])),
        )?;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let reservation = MemoryConsumer::new("counts").register(&pool);
        assert!(!reserve_counts(&dict, &Totals::new(), &reservation));
        let batches =
            batch_counts(&output_schema(DataType::Utf8), &dict).collect::<Result<Vec<_>>>()?;
        assert_eq!(batches.len(), 1);
        let rows = &batches[0];
        assert_eq!(rows.num_rows(), 1);
        assert_eq!(rows.column(0).as_string::<i32>().value(0), value);
        assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![8192]));
        Ok(())
    }

    #[tokio::test]
    async fn test_counts_resume_aggregation_after_flush() -> Result<()> {
        // Each batch fits alone, but the first two exceed the key budget together.
        let large = "a".repeat(200 * 1024);
        let repeated = "b".repeat(64 * 1024);
        let input = [&large, &repeated, &repeated, &repeated]
            .map(|key| Ok(DictionaryCountBatch::Counts(vec![(Some(key.clone()), 1)])));
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let mut stream = PositionCountExec::count_stream(
            futures::stream::iter(input).boxed(),
            Arc::new(PhysicalColumn::new("key", 0)),
            output_schema(DataType::Utf8),
            MemoryConsumer::new("test").register(&pool),
        );

        let mut partials = Vec::new();
        while let Some(batch) = stream.try_next().await? {
            let keys = batch.column(0).as_string::<i32>();
            let counts = batch.column(1).as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                partials.push((keys.value(row).len(), counts.value(row)));
            }
        }
        assert_eq!(
            partials,
            [(large.len(), 1), (repeated.len(), 1), (repeated.len(), 2)]
        );
        Ok(())
    }

    #[test]
    fn test_dictionary_budget_fallback() -> Result<()> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
        let reservation = MemoryConsumer::new("counts").register(&pool);
        let dict = DictionaryArray::try_new(
            Int32Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec![Some("a"), None])),
        )?;
        let totals = Totals::new();
        assert!(reserve_counts(&dict, &totals, &reservation));
        assert!(pool.reserved() > 0);
        reservation.free();
        assert_eq!(pool.reserved(), 0);

        let held = MemoryConsumer::new("held").register(&pool);
        held.try_grow(4096)?;
        assert!(!reserve_counts(&dict, &totals, &reservation));
        let batches =
            batch_counts(&output_schema(DataType::Utf8View), &dict).collect::<Result<Vec<_>>>()?;
        assert_eq!(batches.len(), 1);
        let rows = &batches[0];
        assert_eq!(
            rows.column(0).as_string_view().iter().collect::<Vec<_>>(),
            vec![None, Some("a"), None]
        );
        assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![1, 1, 1]));
        held.free();

        let wide = DictionaryArray::try_new(
            Int32Array::from_iter_values(0..=MAX_GROUPS as i32),
            Arc::new(StringArray::from(vec!["x"; MAX_GROUPS + 2])),
        )?;
        assert!(!reserve_counts(&wide, &totals, &reservation));
        let batches =
            batch_counts(&output_schema(DataType::Utf8View), &wide).collect::<Result<Vec<_>>>()?;
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), MAX_GROUPS);
        assert_eq!(batches[1].num_rows(), 1);
        Ok(())
    }
}
