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

//! Multi-result percentiles candidate for local and FE sharing.
//!
//! Every eligible column cluster becomes one internal AggregateUDF returning a
//! small Struct of percentile results; `get_field` projects each result. Local
//! inputs are Float64 columns, FE inputs are `Struct{List<Float64>}` state
//! columns. The UDAF partial state is a `LargeList<Float64>` of samples, and
//! final/single evaluation selects every percentile in place on the same
//! mutable sample slice. This rewrite runs only before physical planning, so
//! the internal UDAF never enters the datanode protocol.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::mem::{size_of, size_of_val};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Float64Builder, LargeListArray, ListArray,
    StructArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use common_function::aggrs::aggr_wrapper::{MergeWrapper, get_aggr_func};
use datafusion::functions::core::get_field;
use datafusion::functions_aggregate::percentile_cont::PercentileCont;
use datafusion_common::cast::{
    as_float64_array, as_large_list_array, as_list_array, as_struct_array,
};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, ScalarValue, exec_datafusion_err,
};
use datafusion_expr::expr::{AggregateFunction, Alias};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion_expr::{
    Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, EmitTo, Expr, ExprSchemable,
    GroupsAccumulator, LogicalPlan, Projection, Signature, Volatility,
};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{Column as PhysicalColumn, Literal};

const SHARED_STATE_BASE_NAME: &str = "__greptime_shared_percentile_state";
const SHARED_PERCENTILE_FUNC_NAME: &str = "__greptime_shared_percentiles";
const INTERPOLATION_PRECISION: f64 = 1_000_000.0;

/// Returns `Some` only when the borrowed plan has an aggregate that needs the rewrite,
/// so unrelated SQL is neither cloned nor transformed. The caller falls back to the
/// original `&LogicalPlan` on `None`.
pub(crate) fn share_percentiles(plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    let mut rewritable = false;
    let _ = plan.apply(|node| {
        if let LogicalPlan::Aggregate(aggregate) = node
            && collect_clusters(aggregate).is_some()
        {
            rewritable = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });
    if !rewritable {
        return Ok(None);
    }

    let rewritten = plan.clone().transform_up(|plan| {
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            return Ok(Transformed::no(plan));
        };
        match rewrite_aggregate(aggregate) {
            Ok(Some(rewritten)) => Ok(Transformed::yes(rewritten)),
            Ok(None) => Ok(Transformed::no(plan)),
            Err(err) => {
                common_telemetry::debug!(
                    "Falling back to the original percentile aggregate plan: {err}"
                );
                Ok(Transformed::no(plan))
            }
        }
    })?;
    Ok(rewritten.transformed.then_some(rewritten.data))
}

fn rewrite_aggregate(aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
    if aggregate
        .group_expr
        .iter()
        .any(|expr| matches!(expr, Expr::GroupingSet(_)))
    {
        return Ok(None);
    }

    let group_len = aggregate.group_expr.len();
    let aggr_len = aggregate.aggr_expr.len();
    if aggregate.schema.fields().len() != group_len + aggr_len {
        return Ok(None);
    }
    let Some((clusters, cluster_of)) = collect_clusters(aggregate) else {
        return Ok(None);
    };

    let mut used_names: HashSet<String> = aggregate
        .schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let mut lower_exprs = Vec::with_capacity(aggr_len);
    let mut shared_lower_pos = vec![None; clusters.len()];
    for (cluster_index, cluster) in clusters.iter().enumerate() {
        if cluster.members.len() < 2 {
            continue;
        }
        let name = unique_name(&mut used_names, SHARED_STATE_BASE_NAME);
        let percentiles = cluster
            .members
            .iter()
            .map(|(_, percentile)| *percentile)
            .collect();
        let shared_expr = shared_aggregate_expr(&cluster.input, percentiles, name);
        shared_lower_pos[cluster_index] = Some(lower_exprs.len());
        lower_exprs.push(shared_expr);
    }

    let mut placements = Vec::with_capacity(aggr_len);
    for (index, expr) in aggregate.aggr_expr.iter().enumerate() {
        if let Some((cluster_index, field_index)) = cluster_of[index]
            && let Some(lower_pos) = shared_lower_pos[cluster_index]
        {
            placements.push(ProjectionSource::Shared {
                lower_pos,
                field_index,
            });
        } else {
            let lower_pos = lower_exprs.len();
            lower_exprs.push(expr.clone());
            placements.push(ProjectionSource::Kept { lower_pos });
        }
    }

    let lower = Aggregate::try_new(
        Arc::clone(&aggregate.input),
        aggregate.group_expr.clone(),
        lower_exprs,
    )?;
    let lower_plan = LogicalPlan::Aggregate(lower);
    let lower_schema = lower_plan.schema();

    let mut exprs = Vec::with_capacity(group_len + aggr_len);
    for index in 0..group_len {
        exprs.push(column_from_schema(lower_schema, index));
    }
    for (index, source) in placements.into_iter().enumerate() {
        let output_field = aggregate.schema.qualified_field(group_len + index);
        match source {
            ProjectionSource::Kept { lower_pos } => {
                exprs.push(column_from_schema(lower_schema, group_len + lower_pos));
            }
            ProjectionSource::Shared {
                lower_pos,
                field_index,
            } => {
                let state_column = column_from_schema(lower_schema, group_len + lower_pos);
                let evaluated = get_field().call(vec![
                    state_column,
                    Expr::Literal(ScalarValue::Utf8(Some(percentile_field(field_index))), None),
                ]);
                exprs.push(Expr::Alias(Alias::new(
                    evaluated,
                    output_field.0.cloned(),
                    output_field.1.name().clone(),
                )));
            }
        }
    }

    let projection =
        Projection::try_new_with_schema(exprs, Arc::new(lower_plan), aggregate.schema.clone())?;
    Ok(Some(LogicalPlan::Projection(projection)))
}

enum ProjectionSource {
    Kept {
        lower_pos: usize,
    },
    Shared {
        lower_pos: usize,
        field_index: usize,
    },
}

struct PercentileCluster {
    input: Expr,
    members: Vec<(usize, f64)>,
}

struct EligiblePercentile {
    input: Expr,
    percentile: f64,
}

/// Maps an aggregate expression index to its cluster number and member field index.
type ClusterMemberIndex = Vec<Option<(usize, usize)>>;

/// Returns all eligible clusters and each aggregate index's cluster number and
/// member field index. `None` means no cluster has at least two percentile
/// calls to share.
fn collect_clusters(aggregate: &Aggregate) -> Option<(Vec<PercentileCluster>, ClusterMemberIndex)> {
    let schema = aggregate.input.schema().as_ref();
    let mut clusters: Vec<PercentileCluster> = Vec::new();
    let mut cluster_of = vec![None; aggregate.aggr_expr.len()];
    for (index, expr) in aggregate.aggr_expr.iter().enumerate() {
        let Some(eligible) = eligible_percentile(expr, schema) else {
            continue;
        };
        let (cluster_index, field_index) = if let Some((cluster_index, cluster)) = clusters
            .iter_mut()
            .enumerate()
            .find(|(_, cluster)| cluster.input == eligible.input)
        {
            let field_index = cluster.members.len();
            cluster.members.push((index, eligible.percentile));
            (cluster_index, field_index)
        } else {
            let cluster_index = clusters.len();
            clusters.push(PercentileCluster {
                input: eligible.input,
                members: vec![(index, eligible.percentile)],
            });
            (cluster_index, 0)
        };
        cluster_of[index] = Some((cluster_index, field_index));
    }
    clusters
        .iter()
        .any(|cluster| cluster.members.len() >= 2)
        .then_some((clusters, cluster_of))
}

fn eligible_percentile(expr: &Expr, schema: &DFSchema) -> Option<EligiblePercentile> {
    let aggregate = get_aggr_func(expr)?;
    let params = &aggregate.params;
    if params.distinct || params.filter.is_some() || params.null_treatment.is_some() {
        return None;
    }

    if aggregate.func.inner().is::<PercentileCont>() {
        let [value, percentile] = params.args.as_slice() else {
            return None;
        };
        if !matches!(value, Expr::Column(_)) {
            return None;
        }
        let descending = match params.order_by.as_slice() {
            [] => false,
            [sort] if &sort.expr == value => !sort.asc,
            _ => return None,
        };
        let Expr::Literal(ScalarValue::Float64(Some(percentile)), _) = percentile else {
            return None;
        };
        if !legal_percentile(*percentile) {
            return None;
        }
        let (_, field) = value.to_field(schema).ok()?;
        if field.data_type() != &DataType::Float64 {
            return None;
        }
        return Some(EligiblePercentile {
            input: value.clone(),
            percentile: if descending {
                1.0 - percentile
            } else {
                *percentile
            },
        });
    }

    if !params.order_by.is_empty() {
        return None;
    }
    let merge = aggregate.func.inner().downcast_ref::<MergeWrapper>()?;
    let [state_arg] = params.args.as_slice() else {
        return None;
    };
    if !matches!(state_arg, Expr::Column(_)) {
        return None;
    }
    let (_, state_field) = state_arg.to_field(schema).ok()?;
    let DataType::Struct(state_fields) = state_field.data_type() else {
        return None;
    };
    if state_fields.len() != 1 {
        return None;
    }
    let DataType::List(sample_field) = state_fields[0].data_type() else {
        return None;
    };
    if sample_field.data_type() != &DataType::Float64 {
        return None;
    }

    let original = merge.original_aggregate_expr();
    if !merge.inner().inner().is::<PercentileCont>()
        || !original.fun().inner().is::<PercentileCont>()
        || original.is_distinct()
        || original.ignore_nulls()
        || original.is_reversed()
    {
        return None;
    }
    let args = original.expressions();
    let [value, percentile] = args.as_slice() else {
        return None;
    };
    value.as_ref().downcast_ref::<PhysicalColumn>()?;
    let descending = match original.order_bys() {
        [] => false,
        [sort] if sort.expr.as_ref() == value.as_ref() => sort.options.descending,
        _ => return None,
    };
    let percentile = physical_literal_percentile(percentile.as_ref())?;
    Some(EligiblePercentile {
        input: state_arg.clone(),
        percentile: if descending {
            1.0 - percentile
        } else {
            percentile
        },
    })
}

fn physical_literal_percentile(expr: &dyn PhysicalExpr) -> Option<f64> {
    let literal = expr.downcast_ref::<Literal>()?;
    match literal.value() {
        ScalarValue::Float64(Some(percentile)) if legal_percentile(*percentile) => {
            Some(*percentile)
        }
        _ => None,
    }
}

fn legal_percentile(percentile: f64) -> bool {
    percentile.is_finite() && (0.0..=1.0).contains(&percentile)
}

fn shared_aggregate_expr(input: &Expr, percentiles: Vec<f64>, name: String) -> Expr {
    let udaf = AggregateUDF::from(SharedPercentiles::new(percentiles));
    Expr::AggregateFunction(AggregateFunction::new_udf(
        Arc::new(udaf),
        vec![input.clone()],
        false,
        None,
        vec![],
        None,
    ))
    .alias(name)
}

fn unique_name(used_names: &mut HashSet<String>, base: &str) -> String {
    let mut name = base.to_string();
    let mut suffix = 0;
    while used_names.contains(&name) {
        suffix += 1;
        name = format!("{base}_{suffix}");
    }
    used_names.insert(name.clone());
    name
}

fn column_from_schema(schema: &DFSchema, index: usize) -> Expr {
    let (qualifier, field) = schema.qualified_field(index);
    Expr::Column(Column::new(qualifier.cloned(), field.name().clone()))
}

fn percentile_field(index: usize) -> String {
    format!("p{index}")
}

fn is_list_float64(data_type: &DataType) -> bool {
    matches!(data_type, DataType::List(field) if field.data_type() == &DataType::Float64)
}

fn samples_field() -> FieldRef {
    Arc::new(Field::new_list_field(DataType::Float64, true))
}

fn samples_data_type() -> DataType {
    DataType::LargeList(samples_field())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InputKind {
    Local,
    MergedState,
}

impl InputKind {
    fn from_type(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::Float64 => Some(Self::Local),
            DataType::Struct(fields)
                if fields.len() == 1 && is_list_float64(fields[0].data_type()) =>
            {
                Some(Self::MergedState)
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SharedPercentiles {
    signature: Signature,
    percentile_bits: Vec<u64>,
    fields: Fields,
}

impl SharedPercentiles {
    fn new(percentiles: Vec<f64>) -> Self {
        let fields: Fields = (0..percentiles.len())
            .map(|index| Arc::new(Field::new(percentile_field(index), DataType::Float64, true)))
            .collect::<Vec<FieldRef>>()
            .into();
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            percentile_bits: percentiles.into_iter().map(|p| p.to_bits()).collect(),
            fields,
        }
    }

    fn percentiles(&self) -> Vec<f64> {
        self.percentile_bits
            .iter()
            .map(|bits| f64::from_bits(*bits))
            .collect()
    }
}

impl AggregateUDFImpl for SharedPercentiles {
    fn name(&self) -> &str {
        SHARED_PERCENTILE_FUNC_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [data_type] if InputKind::from_type(data_type).is_some() => {
                Ok(DataType::Struct(self.fields.clone()))
            }
            other => Err(DataFusionError::Internal(format!(
                "{SHARED_PERCENTILE_FUNC_NAME} expects Float64 or Struct{{List<Float64>}}, got {other:?}"
            ))),
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "samples"),
            samples_data_type(),
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let input = input_kind_from_args(&args)?;
        Ok(Box::new(PercentileAccumulator::new(
            self.percentiles(),
            self.fields.clone(),
            input,
        )))
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let input = input_kind_from_args(&args)?;
        Ok(Box::new(PercentileGroupsAccumulator::new(
            self.percentiles(),
            self.fields.clone(),
            input,
        )))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }
}

fn input_kind_from_args(args: &AccumulatorArgs<'_>) -> Result<InputKind> {
    let [field] = args.expr_fields else {
        return Err(DataFusionError::Internal(format!(
            "{SHARED_PERCENTILE_FUNC_NAME} expects one argument"
        )));
    };
    InputKind::from_type(field.data_type()).ok_or_else(|| {
        DataFusionError::Internal(format!(
            "{SHARED_PERCENTILE_FUNC_NAME} got unsupported input type {:?}",
            field.data_type()
        ))
    })
}

#[derive(Debug)]
struct PercentileAccumulator {
    samples: Vec<f64>,
    percentiles: Vec<f64>,
    fields: Fields,
    input: InputKind,
}

impl PercentileAccumulator {
    fn new(percentiles: Vec<f64>, fields: Fields, input: InputKind) -> Self {
        Self {
            samples: Vec::new(),
            percentiles,
            fields,
            input,
        }
    }
}

impl Accumulator for PercentileAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let input = values.first().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "{SHARED_PERCENTILE_FUNC_NAME} expects one argument"
            ))
        })?;
        match self.input {
            InputKind::Local => {
                let array = as_float64_array(input.as_ref())?;
                append_float_array(&mut self.samples, array)?;
            }
            InputKind::MergedState => {
                let state = as_struct_array(input.as_ref())?;
                let lists = state_list_column(state)?;
                for row in 0..state.len() {
                    if state.is_null(row) {
                        continue;
                    }
                    append_state_row(&mut self.samples, lists, row)?;
                }
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let state = states.first().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "{SHARED_PERCENTILE_FUNC_NAME} expects one state array"
            ))
        })?;
        let lists = as_large_list_array(state.as_ref())?;
        for row in 0..lists.len() {
            if lists.is_null(row) {
                continue;
            }
            append_large_list_row(&mut self.samples, lists, row)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut builders = new_builders(self.percentiles.len(), 1);
        evaluate_group_into(
            &mut builders,
            &self.percentiles,
            self.samples.as_mut_slice(),
        );
        Ok(ScalarValue::Struct(Arc::new(finish_struct(
            &self.fields,
            builders,
        ))))
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let list = single_list_array(std::mem::take(&mut self.samples));
        Ok(vec![ScalarValue::LargeList(Arc::new(list))])
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.samples.capacity() * size_of::<f64>()
            + self.percentiles.capacity() * size_of::<f64>()
    }
}

#[derive(Debug)]
struct PercentileGroupsAccumulator {
    groups: Vec<Vec<f64>>,
    percentiles: Vec<f64>,
    fields: Fields,
    input: InputKind,
}

impl PercentileGroupsAccumulator {
    fn new(percentiles: Vec<f64>, fields: Fields, input: InputKind) -> Self {
        Self {
            groups: Vec::new(),
            percentiles,
            fields,
            input,
        }
    }
}

impl GroupsAccumulator for PercentileGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let input = values.first().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "{SHARED_PERCENTILE_FUNC_NAME} expects one argument"
            ))
        })?;
        self.groups.resize(total_num_groups, Vec::new());
        match self.input {
            InputKind::Local => {
                let array = as_float64_array(input.as_ref())?;
                for (row, &group) in group_indices.iter().enumerate() {
                    if !filter_keeps(opt_filter, row) || array.is_null(row) {
                        continue;
                    }
                    append_sample(&mut self.groups[group], array.value(row))?;
                }
            }
            InputKind::MergedState => {
                let state = as_struct_array(input.as_ref())?;
                let lists = state_list_column(state)?;
                for (row, &group) in group_indices.iter().enumerate() {
                    if !filter_keeps(opt_filter, row) || state.is_null(row) {
                        continue;
                    }
                    append_state_row(&mut self.groups[group], lists, row)?;
                }
            }
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        let state = values.first().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "{SHARED_PERCENTILE_FUNC_NAME} expects one state array"
            ))
        })?;
        self.groups.resize(total_num_groups, Vec::new());
        let lists = as_large_list_array(state.as_ref())?;
        for (row, &group) in group_indices.iter().enumerate() {
            if lists.is_null(row) {
                continue;
            }
            append_large_list_row(&mut self.groups[group], lists, row)?;
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let mut emitted = emit_to.take_needed(&mut self.groups);
        let mut builders = new_builders(self.percentiles.len(), emitted.len());
        for samples in &mut emitted {
            evaluate_group_into(&mut builders, &self.percentiles, samples.as_mut_slice());
        }
        Ok(Arc::new(finish_struct(&self.fields, builders)) as ArrayRef)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let emitted = emit_to.take_needed(&mut self.groups);
        let list = large_list_array(emitted)?;
        Ok(vec![Arc::new(list) as ArrayRef])
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let input = values.first().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "{SHARED_PERCENTILE_FUNC_NAME} expects one argument"
            ))
        })?;
        let len = input.len();
        let mut flat = Vec::new();
        let mut offsets = Vec::new();
        reserve_vec(&mut offsets, len + 1, "percentile offsets")?;
        offsets.push(0i64);
        let mut validity = Vec::new();
        reserve_vec(&mut validity, len, "percentile validity")?;
        match self.input {
            InputKind::Local => {
                let array = as_float64_array(input.as_ref())?;
                reserve_vec(
                    &mut flat,
                    array.len() - array.null_count(),
                    "percentile samples",
                )?;
                for row in 0..len {
                    let keep = filter_keeps(opt_filter, row) && array.is_valid(row);
                    if keep {
                        flat.push(array.value(row));
                    }
                    offsets.push(flat.len() as i64);
                    validity.push(keep);
                }
            }
            InputKind::MergedState => {
                let state = as_struct_array(input.as_ref())?;
                let lists = state_list_column(state)?;
                for row in 0..len {
                    let keep =
                        filter_keeps(opt_filter, row) && state.is_valid(row) && lists.is_valid(row);
                    if keep {
                        append_state_row(&mut flat, lists, row)?;
                    }
                    offsets.push(flat.len() as i64);
                    validity.push(keep);
                }
            }
        }
        let nulls = if validity.iter().any(|valid| !*valid) {
            Some(NullBuffer::from(validity))
        } else {
            None
        };
        let list = LargeListArray::new(
            samples_field(),
            OffsetBuffer::<i64>::new(ScalarBuffer::from(offsets)),
            Arc::new(Float64Array::from(flat)),
            nulls,
        );
        Ok(vec![Arc::new(list) as ArrayRef])
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.groups.capacity() * size_of::<Vec<f64>>()
            + self
                .groups
                .iter()
                .map(|group| group.capacity() * size_of::<f64>())
                .sum::<usize>()
            + self.percentiles.capacity() * size_of::<f64>()
    }
}

fn new_builders(count: usize, rows: usize) -> Vec<Float64Builder> {
    (0..count)
        .map(|_| Float64Builder::with_capacity(rows))
        .collect()
}

fn finish_struct(fields: &Fields, builders: Vec<Float64Builder>) -> StructArray {
    let columns: Vec<ArrayRef> = builders
        .into_iter()
        .map(|mut builder| Arc::new(builder.finish()) as ArrayRef)
        .collect();
    StructArray::new(fields.clone(), columns, None)
}

fn evaluate_group_into(builders: &mut [Float64Builder], percentiles: &[f64], samples: &mut [f64]) {
    for (builder, &percentile) in builders.iter_mut().zip(percentiles) {
        builder.append_option(percentile_cont_float64(&mut *samples, percentile));
    }
}

fn single_list_array(samples: Vec<f64>) -> LargeListArray {
    let len = samples.len() as i64;
    LargeListArray::new(
        samples_field(),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i64, len])),
        Arc::new(Float64Array::from(samples)),
        None,
    )
}

fn reserve_vec<T>(values: &mut Vec<T>, additional: usize, what: &str) -> Result<()> {
    values
        .try_reserve(additional)
        .map_err(|err| exec_datafusion_err!("failed to reserve {additional} {what}: {err}"))
}

fn filter_keeps(opt_filter: Option<&BooleanArray>, row: usize) -> bool {
    opt_filter.is_none_or(|filter| !filter.is_null(row) && filter.value(row))
}

fn append_sample(samples: &mut Vec<f64>, value: f64) -> Result<()> {
    if samples.len() == samples.capacity() {
        reserve_vec(samples, 1, "percentile samples")?;
    }
    samples.push(value);
    Ok(())
}

fn large_list_array(groups: Vec<Vec<f64>>) -> Result<LargeListArray> {
    if groups.len() == 1 {
        return Ok(single_list_array(
            groups.into_iter().next().unwrap_or_default(),
        ));
    }
    let total: usize = groups.iter().map(Vec::len).sum();
    let mut offsets = Vec::new();
    reserve_vec(&mut offsets, groups.len() + 1, "percentile offsets")?;
    offsets.push(0i64);
    let mut values = Vec::new();
    reserve_vec(&mut values, total, "percentile samples")?;
    for mut group in groups {
        values.append(&mut group);
        offsets.push(values.len() as i64);
    }
    Ok(LargeListArray::new(
        samples_field(),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Arc::new(Float64Array::from(values)),
        None,
    ))
}

fn append_float_array(samples: &mut Vec<f64>, values: &Float64Array) -> Result<()> {
    let additional = values.len() - values.null_count();
    reserve_vec(samples, additional, "percentile samples")?;
    if values.null_count() == 0 {
        samples.extend_from_slice(values.values());
    } else {
        samples.extend(values.iter().flatten());
    }
    Ok(())
}

fn append_state_row(samples: &mut Vec<f64>, lists: &ListArray, row: usize) -> Result<()> {
    if lists.is_null(row) {
        return Ok(());
    }
    let inner: ArrayRef = lists.value(row);
    append_float_array(samples, as_float64_array(inner.as_ref())?)
}

fn append_large_list_row(samples: &mut Vec<f64>, lists: &LargeListArray, row: usize) -> Result<()> {
    let inner: ArrayRef = lists.value(row);
    append_float_array(samples, as_float64_array(inner.as_ref())?)
}

fn state_list_column(state: &StructArray) -> Result<&ListArray> {
    if state.num_columns() != 1 {
        return Err(DataFusionError::Internal(
            "percentile state struct must have one sample list".into(),
        ));
    }
    as_list_array(state.column(0).as_ref())
}

// Mirrors `calculate_percentile::<Float64Type>` in DataFusion `percentile_cont.rs`
// (DataFusion 55.1.0, GreptimeTeam/datafusion rev
// 3b867ce549509e2a22c182e0ac7777196010d4a5, lines 830-900, Apache-2.0):
// total-order compare, endpoints, in-place selection and 1e6-truncated interpolation.
fn percentile_cont_float64(values: &mut [f64], percentile: f64) -> Option<f64> {
    let len = values.len();
    if len == 0 {
        None
    } else if len == 1 {
        Some(values[0])
    } else if percentile == 0.0 {
        values.iter().copied().min_by(compare_f64)
    } else if percentile == 1.0 {
        values.iter().copied().max_by(compare_f64)
    } else {
        let index = percentile * ((len - 1) as f64);
        let lower_index = index.floor() as usize;
        let upper_index = index.ceil() as usize;
        if lower_index == upper_index {
            let (_, value, _) = values.select_nth_unstable_by(lower_index, compare_f64);
            Some(*value)
        } else {
            let (_, lower_value, _) = values.select_nth_unstable_by(lower_index, compare_f64);
            let lower_value = *lower_value;
            let (_, upper_value, _) = values.select_nth_unstable_by(upper_index, compare_f64);
            let upper_value = *upper_value;
            let fraction = index - (lower_index as f64);
            let scaled = (fraction * INTERPOLATION_PRECISION) as usize;
            let weight = scaled as f64 / INTERPOLATION_PRECISION;
            Some(lower_value + (upper_value - lower_value) * weight)
        }
    }
}

fn compare_f64(left: &f64, right: &f64) -> Ordering {
    left.total_cmp(right)
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{Float64Type, Int64Type};
    use arrow::record_batch::RecordBatch;
    use common_function::aggrs::aggr_wrapper::StateMergeHelper;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::context::SessionConfig;
    use datafusion::functions_aggregate::average::avg_udaf;
    use datafusion::functions_aggregate::percentile_cont::percentile_cont_udaf;
    use datafusion::physical_plan::collect;
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    use datafusion_expr::{
        Accumulator, EmitTo, Expr, GroupsAccumulator, LogicalPlanBuilder, Values, col, lit,
    };

    use super::*;

    fn pct_values(rows: &[(i64, Option<f64>)]) -> LogicalPlan {
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Arc::new(Field::new("grp", DataType::Int64, true)),
                Arc::new(Field::new("pct", DataType::Float64, true)),
            ]
            .into(),
            Default::default(),
        )
        .unwrap();
        let values = rows
            .iter()
            .map(|(grp, pct)| {
                vec![
                    lit(*grp),
                    match pct {
                        Some(value) => lit(*value),
                        None => lit(ScalarValue::Float64(None)),
                    },
                ]
            })
            .collect();
        LogicalPlan::Values(Values {
            schema: Arc::new(schema),
            values,
        })
    }

    fn input_plan() -> LogicalPlan {
        let mut rows = vec![
            (1, Some(1.0)),
            (1, Some(2.0)),
            (1, None),
            (1, Some(3.0)),
            (1, Some(4.0)),
            (2, Some(5.0)),
            (2, None),
            (2, Some(5.0)),
            (2, None),
        ];
        rows.extend((0..32).map(|_| (3, None)));
        pct_values(&rows)
    }

    fn percentile_expr(
        value: Expr,
        percentile: Expr,
        distinct: bool,
        filter: Option<Box<Expr>>,
        order_by: Vec<datafusion_expr::SortExpr>,
    ) -> Expr {
        Expr::AggregateFunction(AggregateFunction::new_udf(
            percentile_cont_udaf(),
            vec![value, percentile],
            distinct,
            filter,
            order_by,
            None,
        ))
    }

    fn ordered_pct(ascending: bool, alias: &str) -> Expr {
        percentile_expr(
            col("pct"),
            lit(0.25f64),
            false,
            None,
            vec![col("pct").sort(ascending, true)],
        )
        .alias(alias)
    }

    fn session() -> datafusion::execution::SessionState {
        SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(1))
            .with_default_features()
            .build()
    }

    fn collect_rows(batches: &[RecordBatch]) -> Vec<(i64, Vec<Option<f64>>)> {
        let mut rows = Vec::new();
        for batch in batches {
            let groups = batch.column(0).as_primitive::<Int64Type>();
            let columns: Vec<_> = (1..batch.num_columns())
                .map(|index| batch.column(index).as_primitive::<Float64Type>())
                .collect();
            for row in 0..batch.num_rows() {
                rows.push((
                    groups.value(row),
                    columns
                        .iter()
                        .map(|column| (!column.is_null(row)).then(|| column.value(row)))
                        .collect(),
                ));
            }
        }
        rows.sort_by_key(|(grp, _)| *grp);
        rows
    }

    async fn run_plan(plan: &LogicalPlan) -> Vec<(i64, Vec<Option<f64>>)> {
        let session = session();
        let physical = DefaultPhysicalPlanner::default()
            .create_physical_plan(plan, &session)
            .await
            .unwrap();
        let batches = collect(physical, session.task_ctx()).await.unwrap();
        collect_rows(&batches)
    }

    fn assert_same_rows(actual: &[(i64, Vec<Option<f64>>)], expected: &[(i64, Vec<Option<f64>>)]) {
        assert_eq!(actual.len(), expected.len());
        for ((actual_grp, actual_values), (expected_grp, expected_values)) in
            actual.iter().zip(expected)
        {
            assert_eq!(actual_grp, expected_grp);
            assert_eq!(actual_values.len(), expected_values.len());
            for (actual_value, expected_value) in actual_values.iter().zip(expected_values) {
                match (actual_value, expected_value) {
                    (None, None) => {}
                    (Some(actual_value), Some(expected_value)) => {
                        if actual_value.is_nan() || expected_value.is_nan() {
                            assert!(
                                actual_value.is_nan() && expected_value.is_nan(),
                                "NaN mismatch: {actual_value} vs {expected_value}"
                            );
                        } else {
                            assert_eq!(
                                actual_value.to_bits(),
                                expected_value.to_bits(),
                                "value mismatch: {actual_value} vs {expected_value}"
                            );
                        }
                    }
                    _ => panic!("null mismatch: {actual_value:?} vs {expected_value:?}"),
                }
            }
        }
    }

    #[tokio::test]
    async fn shares_local_percentiles_with_avg_nulls_and_interpolation() {
        let aggr_exprs = vec![
            percentile_expr(col("pct"), lit(0.25f64), false, None, vec![]).alias("p25"),
            percentile_expr(col("pct"), lit(0.5f64), false, None, vec![]).alias("p50"),
            percentile_expr(col("pct"), lit(0.75f64), false, None, vec![]).alias("p75"),
            percentile_expr(col("pct"), lit(0.9f64), false, None, vec![]).alias("p90"),
            percentile_expr(col("pct"), lit(0.95f64), false, None, vec![]).alias("p95"),
            percentile_expr(col("pct"), lit(0.99f64), false, None, vec![]).alias("p99"),
            avg_udaf().call(vec![col("pct")]).alias("avg_pct"),
        ];
        let aggregate = LogicalPlanBuilder::from(input_plan())
            .aggregate(vec![col("grp")], aggr_exprs)
            .unwrap()
            .build()
            .unwrap();
        let original = LogicalPlanBuilder::from(aggregate)
            .project(vec![
                col("grp"),
                col("p25"),
                col("p50"),
                col("p75"),
                col("p90"),
                col("p95"),
                col("p99"),
                (col("p99") / col("p50")).alias("p99_over_p50"),
                col("avg_pct"),
            ])
            .unwrap()
            .sort(vec![col("grp").sort(true, true)])
            .unwrap()
            .build()
            .unwrap();

        let rewritten = share_percentiles(&original)
            .unwrap()
            .expect("local percentiles must be shared");
        assert_eq!(rewritten.schema(), original.schema());
        let field_names: Vec<_> = rewritten
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(
            field_names,
            vec![
                "grp",
                "p25",
                "p50",
                "p75",
                "p90",
                "p95",
                "p99",
                "p99_over_p50",
                "avg_pct"
            ]
        );

        let LogicalPlan::Sort(sort) = &rewritten else {
            panic!("expected sort");
        };
        let LogicalPlan::Projection(top) = sort.input.as_ref() else {
            panic!("expected ratio projection");
        };
        let LogicalPlan::Projection(evaluated) = top.input.as_ref() else {
            panic!("expected percentile projection");
        };
        let LogicalPlan::Aggregate(lower) = evaluated.input.as_ref() else {
            panic!("expected shared aggregate");
        };
        assert_eq!(lower.aggr_expr.len(), 2);
        assert_eq!(
            lower
                .aggr_expr
                .iter()
                .filter(|expr| {
                    get_aggr_func(expr)
                        .is_some_and(|func| func.func.inner().is::<SharedPercentiles>())
                })
                .count(),
            1
        );
        assert!(!lower.aggr_expr.iter().any(|expr| {
            get_aggr_func(expr).is_some_and(|func| func.func.inner().is::<PercentileCont>())
        }));
        assert_eq!(
            evaluated
                .expr
                .iter()
                .filter(|expr| matches!(
                    expr,
                    Expr::Alias(alias)
                        if matches!(
                            alias.expr.as_ref(),
                            Expr::ScalarFunction(func) if func.name() == "get_field"
                        )
                ))
                .count(),
            6
        );

        let expected_rows = run_plan(&original).await;
        let actual_rows = run_plan(&rewritten).await;
        assert_same_rows(&actual_rows, &expected_rows);
        assert_eq!(actual_rows.len(), 3);
        assert_eq!(actual_rows[0].0, 1);
        assert_eq!(actual_rows[0].1[0], Some(1.75));
        assert_eq!(actual_rows[0].1[1], Some(2.5));
        assert_eq!(actual_rows[0].1[2], Some(3.25));
        assert_eq!(actual_rows[1].1[0], Some(5.0));
        assert_eq!(actual_rows[2].0, 3);
        assert!(actual_rows[2].1.iter().all(Option::is_none));
    }

    #[tokio::test]
    async fn shares_ordered_and_direct_percentiles_without_extra_sort() {
        let original = LogicalPlanBuilder::from(pct_values(&[
            (1, Some(1.0)),
            (1, Some(2.0)),
            (1, None),
            (1, Some(3.0)),
            (1, Some(4.0)),
            (2, None),
            (2, None),
        ]))
        .aggregate(
            vec![col("grp")],
            vec![
                ordered_pct(false, "descending"),
                ordered_pct(true, "ascending"),
                percentile_expr(col("pct"), lit(0.75f64), false, None, vec![]).alias("direct"),
            ],
        )
        .unwrap()
        .build()
        .unwrap();
        let rewritten = share_percentiles(&original)
            .unwrap()
            .expect("expected sharing");
        let LogicalPlan::Projection(projection) = &rewritten else {
            panic!("expected projection");
        };
        let LogicalPlan::Aggregate(lower) = projection.input.as_ref() else {
            panic!("expected shared aggregate");
        };
        assert_eq!(lower.aggr_expr.len(), 1);
        let shared = get_aggr_func(&lower.aggr_expr[0]).unwrap();
        assert!(shared.params.order_by.is_empty());
        let spec = shared
            .func
            .inner()
            .downcast_ref::<SharedPercentiles>()
            .unwrap();
        assert_eq!(spec.percentiles(), vec![0.75, 0.25, 0.75]);
        let physical = DefaultPhysicalPlanner::default()
            .create_physical_plan(&rewritten, &session())
            .await
            .unwrap();
        let physical_display = datafusion::physical_plan::displayable(physical.as_ref())
            .indent(true)
            .to_string();
        assert!(!physical_display.contains("SortExec"), "{physical_display}");
        let actual = run_plan(&rewritten).await;
        assert_eq!(
            actual,
            vec![
                (1, vec![Some(3.25), Some(1.75), Some(3.25)]),
                (2, vec![None, None, None])
            ]
        );
        for (index, expr) in [
            ordered_pct(false, "descending"),
            ordered_pct(true, "ascending"),
            percentile_expr(col("pct"), lit(0.75f64), false, None, vec![]).alias("direct"),
        ]
        .into_iter()
        .enumerate()
        {
            let native = LogicalPlanBuilder::from(pct_values(&[
                (1, Some(1.0)),
                (1, Some(2.0)),
                (1, None),
                (1, Some(3.0)),
                (1, Some(4.0)),
                (2, None),
                (2, None),
            ]))
            .aggregate(vec![col("grp")], vec![expr])
            .unwrap()
            .build()
            .unwrap();
            for (actual_row, native_row) in actual.iter().zip(run_plan(&native).await) {
                assert_eq!(actual_row.0, native_row.0);
                assert_eq!(actual_row.1[index], native_row.1[0]);
            }
        }
    }

    #[tokio::test]
    async fn shares_ordered_frontend_merges_with_direction_applied_once() {
        let original = LogicalPlanBuilder::from(pct_values(&[
            (1, Some(1.0)),
            (1, Some(2.0)),
            (1, None),
            (1, Some(3.0)),
            (1, Some(4.0)),
            (2, None),
            (2, None),
        ]))
        .aggregate(
            vec![col("grp")],
            vec![
                ordered_pct(false, "descending"),
                ordered_pct(true, "ascending"),
                percentile_expr(col("pct"), lit(0.75f64), false, None, vec![]).alias("direct"),
            ],
        )
        .unwrap()
        .build()
        .unwrap();
        let LogicalPlan::Aggregate(aggr) = original else {
            panic!("expected aggregate");
        };
        let split = StateMergeHelper::split_aggr_node(aggr).unwrap();
        let LogicalPlan::Aggregate(lower) = &split.lower_state else {
            panic!("expected state");
        };
        assert_eq!(lower.aggr_expr.len(), 1);
        assert!(
            get_aggr_func(&lower.aggr_expr[0])
                .unwrap()
                .params
                .order_by
                .is_empty()
        );
        let rewritten = share_percentiles(&split.upper_merge)
            .unwrap()
            .expect("expected FE sharing");
        let LogicalPlan::Projection(projection) = &rewritten else {
            panic!("expected projection");
        };
        let LogicalPlan::Aggregate(shared) = projection.input.as_ref() else {
            panic!("expected shared aggregate");
        };
        assert_eq!(shared.aggr_expr.len(), 1);
        let spec = get_aggr_func(&shared.aggr_expr[0])
            .unwrap()
            .func
            .inner()
            .downcast_ref::<SharedPercentiles>()
            .unwrap();
        assert_eq!(spec.percentiles(), vec![0.75, 0.25, 0.75]);
        let actual = run_plan(&rewritten).await;
        assert_eq!(
            actual,
            vec![
                (1, vec![Some(3.25), Some(1.75), Some(3.25)]),
                (2, vec![None, None, None])
            ]
        );
        assert_same_rows(&actual, &run_plan(&split.upper_merge).await);
    }

    #[tokio::test]
    async fn shares_fe_merge_wrappers_over_multiple_partial_states() {
        let base = LogicalPlanBuilder::from(input_plan())
            .aggregate(
                vec![col("grp")],
                vec![
                    percentile_expr(col("pct"), lit(0.25f64), false, None, vec![]),
                    percentile_expr(col("pct"), lit(0.5f64), false, None, vec![]),
                    percentile_expr(col("pct"), lit(0.75f64), false, None, vec![]),
                ],
            )
            .unwrap()
            .build()
            .unwrap();
        let LogicalPlan::Aggregate(base_aggr) = base else {
            panic!("expected aggregate");
        };
        let split = StateMergeHelper::split_aggr_node(base_aggr).unwrap();
        let LogicalPlan::Aggregate(base_lower) = &split.lower_state else {
            panic!("expected lower state aggregate");
        };
        let LogicalPlan::Aggregate(base_upper) = &split.upper_merge else {
            panic!("expected upper merge aggregate");
        };
        assert_eq!(base_lower.aggr_expr.len(), 1);
        assert_eq!(base_upper.aggr_expr.len(), 3);

        let branch = |rows: &[(i64, Option<f64>)]| {
            LogicalPlan::Aggregate(
                Aggregate::try_new(
                    Arc::new(pct_values(rows)),
                    base_lower.group_expr.clone(),
                    base_lower.aggr_expr.clone(),
                )
                .unwrap(),
            )
        };
        let union = LogicalPlanBuilder::from(branch(&[
            (1, Some(1.0)),
            (1, Some(2.0)),
            (1, None),
            (2, None),
            (2, None),
        ]))
        .union(branch(&[(1, Some(3.0)), (1, Some(4.0)), (2, None)]))
        .unwrap()
        .union(branch(&[(2, None), (3, Some(42.0))]))
        .unwrap()
        .build()
        .unwrap();
        let upper = Aggregate::try_new(
            Arc::new(union),
            base_upper.group_expr.clone(),
            base_upper.aggr_expr.clone(),
        )
        .unwrap();
        let original = LogicalPlanBuilder::from(LogicalPlan::Aggregate(upper))
            .sort(vec![col("grp").sort(true, true)])
            .unwrap()
            .build()
            .unwrap();

        let rewritten = share_percentiles(&original)
            .unwrap()
            .expect("FE partial states must be shared");
        assert_eq!(rewritten.schema(), original.schema());
        let LogicalPlan::Sort(sort) = &rewritten else {
            panic!("expected sort");
        };
        let LogicalPlan::Projection(evaluated) = sort.input.as_ref() else {
            panic!("expected percentile projection");
        };
        let LogicalPlan::Aggregate(shared) = evaluated.input.as_ref() else {
            panic!("expected shared aggregate");
        };
        assert_eq!(shared.aggr_expr.len(), 1);
        assert!(
            get_aggr_func(&shared.aggr_expr[0])
                .is_some_and(|func| func.func.inner().is::<SharedPercentiles>())
        );
        assert_eq!(
            evaluated
                .expr
                .iter()
                .filter(|expr| matches!(
                    expr,
                    Expr::Alias(alias)
                        if matches!(
                            alias.expr.as_ref(),
                            Expr::ScalarFunction(func) if func.name() == "get_field"
                        )
                ))
                .count(),
            3
        );

        let expected_rows = run_plan(&original).await;
        let actual_rows = run_plan(&rewritten).await;
        assert_same_rows(&actual_rows, &expected_rows);
        assert_eq!(actual_rows.len(), 3);
        assert_eq!(actual_rows[0].0, 1);
        assert_eq!(actual_rows[0].1, vec![Some(1.75), Some(2.5), Some(3.25)]);
        assert_eq!(actual_rows[1].0, 2);
        assert!(actual_rows[1].1.iter().all(Option::is_none));
        assert_eq!(actual_rows[2].0, 3);
        assert_eq!(actual_rows[2].1, vec![Some(42.0), Some(42.0), Some(42.0)]);
    }

    #[tokio::test]
    async fn matches_native_at_endpoints_weights_nan_and_signed_zero() {
        let percentiles = [0.0, 1.0, 0.25, 0.333_333_3, 0.5, 0.75, 0.999_999];
        let aggr_exprs: Vec<Expr> = percentiles
            .iter()
            .enumerate()
            .map(|(index, percentile)| {
                percentile_expr(col("pct"), lit(*percentile), false, None, vec![])
                    .alias(format!("p{index}"))
            })
            .collect();
        let rows = vec![
            (1, Some(-1.0)),
            (1, Some(-0.0)),
            (1, Some(0.0)),
            (1, Some(2.0)),
            (1, Some(f64::INFINITY)),
            (1, Some(f64::NAN)),
            (1, None),
            (2, Some(-10.0)),
            (2, Some(3.0)),
            (2, Some(7.0)),
            (3, Some(-0.0)),
            (3, Some(0.0)),
            (4, None),
            (4, None),
        ];
        let original = LogicalPlanBuilder::from(pct_values(&rows))
            .aggregate(vec![col("grp")], aggr_exprs)
            .unwrap()
            .sort(vec![col("grp").sort(true, true)])
            .unwrap()
            .build()
            .unwrap();
        let rewritten = share_percentiles(&original)
            .unwrap()
            .expect("special float percentiles must be shared");
        assert_eq!(rewritten.schema(), original.schema());

        let expected_rows = run_plan(&original).await;
        let actual_rows = run_plan(&rewritten).await;
        assert_same_rows(&actual_rows, &expected_rows);
        assert_eq!(actual_rows.len(), 4);
        assert!(actual_rows[0].1[1].is_some_and(|value| value.is_nan()));
        assert_eq!(
            actual_rows[2].1[0].map(f64::to_bits),
            Some((-0.0f64).to_bits())
        );
        assert_eq!(
            actual_rows[2].1[1].map(f64::to_bits),
            Some(0.0f64.to_bits())
        );
        assert!(actual_rows[3].1.iter().all(Option::is_none));
    }

    #[test]
    fn groups_accumulator_handles_emit_first_all_nulls_empty_and_size() {
        let spec = SharedPercentiles::new(vec![0.0, 0.5, 1.0]);
        let mut acc = PercentileGroupsAccumulator::new(
            spec.percentiles(),
            spec.fields.clone(),
            InputKind::Local,
        );
        let input: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(3.0),
            None,
            Some(2.0),
            Some(1.0),
            Some(9.0),
            Some(8.0),
        ]));
        acc.update_batch(&[input], &[0, 0, 0, 0, 1, 1], None, 3)
            .unwrap();
        assert!(acc.size() >= 2 * size_of::<f64>());
        let first = acc.evaluate(EmitTo::First(1)).unwrap();
        let first = first.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(first.len(), 1);
        for (column, expected) in [(0, 1.0), (1, 2.0), (2, 3.0)] {
            let values = first
                .column(column)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert_eq!(values.value(0), expected);
        }
        let state = acc.state(EmitTo::All).unwrap();
        let state = state[0].as_any().downcast_ref::<LargeListArray>().unwrap();
        assert_eq!(state.len(), 2);
        let values = state.value(0);
        let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
        let values: &[f64] = values.values();
        assert_eq!(values, &[9.0, 8.0][..]);
        assert!(state.value(1).is_empty());

        let mut empty = PercentileGroupsAccumulator::new(
            spec.percentiles(),
            spec.fields.clone(),
            InputKind::Local,
        );
        assert_eq!(empty.evaluate(EmitTo::All).unwrap().len(), 0);
        let empty_input: ArrayRef = Arc::new(Float64Array::from(Vec::<f64>::new()));
        empty.update_batch(&[empty_input], &[], None, 2).unwrap();
        let all = empty.evaluate(EmitTo::All).unwrap();
        let all = all.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(all.len(), 2);
        assert!((0..2).any(|row| (0..3).all(|column| all.column(column).is_null(row))));
    }

    #[test]
    fn accumulator_merges_every_partial_state_row_and_sizes_by_capacity() {
        let spec = SharedPercentiles::new(vec![0.0, 0.5, 1.0]);
        let mut acc =
            PercentileAccumulator::new(spec.percentiles(), spec.fields.clone(), InputKind::Local);
        let state: ArrayRef = Arc::new(large_list_array(vec![vec![3.0, 1.0], vec![2.0]]).unwrap());
        acc.merge_batch(&[state]).unwrap();
        let value = acc.evaluate().unwrap();
        let repeated = acc.evaluate().unwrap();
        assert_eq!(value, repeated);
        let ScalarValue::Struct(value) = value else {
            panic!("expected struct result");
        };
        let column = |value: &StructArray, index: usize| {
            value
                .column(index)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
        };
        assert_eq!(column(&value, 0), 1.0);
        assert_eq!(column(&value, 1), 2.0);
        assert_eq!(column(&value, 2), 3.0);

        let extra: ArrayRef = Arc::new(Float64Array::from(vec![Some(4.0)]));
        acc.update_batch(&[extra]).unwrap();
        let updated = acc.evaluate().unwrap();
        let ScalarValue::Struct(updated) = updated else {
            panic!("expected struct result");
        };
        assert_eq!(column(&updated, 0), 1.0);
        assert_eq!(column(&updated, 1), 2.5);
        assert_eq!(column(&updated, 2), 4.0);

        let mut sized =
            PercentileAccumulator::new(spec.percentiles(), spec.fields.clone(), InputKind::Local);
        let input: ArrayRef = Arc::new(Float64Array::from(vec![1.0; 16]));
        sized.update_batch(&[input]).unwrap();
        assert!(sized.size() >= 16 * size_of::<f64>());
    }

    #[test]
    fn leaves_unsafe_merge_ordering_unchanged() {
        let cases = [
            vec![col("grp").sort(true, true)],
            vec![col("pct").sort(true, true), col("grp").sort(true, true)],
        ];
        for (index, order) in cases.into_iter().enumerate() {
            let plan = LogicalPlanBuilder::from(input_plan())
                .aggregate(
                    vec![col("grp")],
                    vec![
                        percentile_expr(col("pct"), lit(0.25f64), false, None, order)
                            .alias(format!("unsafe_{index}")),
                        percentile_expr(col("pct"), lit(0.75f64), false, None, vec![])
                            .alias(format!("direct_{index}")),
                    ],
                )
                .unwrap()
                .build()
                .unwrap();
            let LogicalPlan::Aggregate(aggr) = plan else {
                panic!("expected aggregate");
            };
            let split = StateMergeHelper::split_aggr_node(aggr).unwrap();
            let LogicalPlan::Aggregate(lower) = &split.lower_state else {
                panic!("expected state aggregate");
            };
            assert_eq!(lower.aggr_expr.len(), 2);
            let LogicalPlan::Aggregate(upper) = &split.upper_merge else {
                panic!("expected merge aggregate");
            };
            assert!(eligible_percentile(&upper.aggr_expr[0], upper.input.schema()).is_none());
            assert!(share_percentiles(&split.upper_merge).unwrap().is_none());
        }
    }

    #[test]
    fn leaves_unsupported_percentile_shapes_unchanged() {
        let cases: Vec<(&str, Vec<Expr>)> = vec![
            (
                "distinct",
                vec![
                    percentile_expr(col("pct"), lit(0.25f64), true, None, vec![]),
                    percentile_expr(col("pct"), lit(0.75f64), true, None, vec![]),
                ],
            ),
            (
                "filter",
                vec![
                    percentile_expr(
                        col("pct"),
                        lit(0.25f64),
                        false,
                        Some(Box::new(col("pct").gt(lit(0.0f64)))),
                        vec![],
                    ),
                    percentile_expr(
                        col("pct"),
                        lit(0.75f64),
                        false,
                        Some(Box::new(col("pct").gt(lit(0.0f64)))),
                        vec![],
                    ),
                ],
            ),
            (
                "mismatched order by",
                vec![
                    percentile_expr(
                        col("pct"),
                        lit(0.25f64),
                        false,
                        None,
                        vec![datafusion_expr::SortExpr::new(col("grp"), true, true)],
                    ),
                    percentile_expr(
                        col("pct"),
                        lit(0.75f64),
                        false,
                        None,
                        vec![datafusion_expr::SortExpr::new(col("grp"), false, true)],
                    ),
                ],
            ),
            (
                "multiple order by expressions",
                vec![
                    percentile_expr(
                        col("pct"),
                        lit(0.25f64),
                        false,
                        None,
                        vec![col("pct").sort(true, true), col("grp").sort(true, true)],
                    ),
                    percentile_expr(
                        col("pct"),
                        lit(0.75f64),
                        false,
                        None,
                        vec![col("pct").sort(false, true), col("grp").sort(true, true)],
                    ),
                ],
            ),
            (
                "null percentile",
                vec![
                    percentile_expr(col("pct"), lit(0.25f64), false, None, vec![]),
                    percentile_expr(
                        col("pct"),
                        lit(ScalarValue::Float64(None)),
                        false,
                        None,
                        vec![],
                    ),
                ],
            ),
            (
                "non-column input",
                vec![
                    percentile_expr(col("pct") + lit(1.0f64), lit(0.25f64), false, None, vec![]),
                    percentile_expr(col("pct") + lit(1.0f64), lit(0.75f64), false, None, vec![]),
                ],
            ),
            (
                "non-literal percentile",
                vec![
                    percentile_expr(col("pct"), col("pct"), false, None, vec![]).alias("np1"),
                    percentile_expr(col("pct"), col("pct") + lit(1.0f64), false, None, vec![])
                        .alias("np2"),
                ],
            ),
            (
                "invalid percentile",
                vec![
                    percentile_expr(col("pct"), lit(0.25f64), false, None, vec![]),
                    percentile_expr(col("pct"), lit(1.5f64), false, None, vec![]),
                ],
            ),
            (
                "single percentile",
                vec![percentile_expr(
                    col("pct"),
                    lit(0.5f64),
                    false,
                    None,
                    vec![],
                )],
            ),
            (
                "single ordered percentile",
                vec![ordered_pct(false, "single_desc")],
            ),
        ];

        for (name, aggr_exprs) in cases {
            let plan = LogicalPlanBuilder::from(input_plan())
                .aggregate(vec![col("grp")], aggr_exprs)
                .unwrap()
                .build()
                .unwrap();
            assert!(
                share_percentiles(&plan).unwrap().is_none(),
                "{name} must stay unchanged"
            );
        }
    }
}
