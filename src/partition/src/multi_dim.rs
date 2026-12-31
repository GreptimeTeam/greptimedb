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

use std::any::Any;
use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, RwLock};

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::{ColumnarValue, Expr};
use datafusion_physical_expr::PhysicalExpr;
use datatypes::arrow;
use datatypes::arrow::array::{
    Array, BooleanArray, BooleanBufferBuilder, NullArray, RecordBatch, UInt32Array, UInt64Array,
};
use datatypes::arrow::buffer::BooleanBuffer;
use datatypes::arrow::compute::prep_null_mask_filter;
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use datatypes::arrow::record_batch::RecordBatchOptions;
use datatypes::data_type::DataType as _;
use datatypes::prelude::Value;
use datatypes::vectors::{Helper, VectorRef};
use mito_codec::batch_modifier::compute_tsid_array;
use mito_codec::tsid::TsidHash;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
    is_metric_engine_internal_column,
};
use store_api::storage::RegionNumber;

use crate::PartitionRule;
use crate::checker::PartitionChecker;
use crate::error::{self, Result, UndefinedColumnSnafu};
use crate::expr::{Operand, PartitionExpr, RestrictedOp, plan_physical_expr};
use crate::function::IcebergHash;
use crate::partition::{PartitionEvalContext, RegionMask};

/// The default region number when no partition exprs are matched.
const DEFAULT_REGION: RegionNumber = 0;

type PhysicalExprCache = Option<Arc<PhysicalPartitionExprs>>;

/// Partition predicates planned for one input schema.
#[derive(Debug)]
struct PhysicalPartitionExprs {
    input_schema: Arc<Schema>,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    /// Input indices of the columns under `iceberg_hash`. Each hash is evaluated
    /// once per batch and appended to the input as `eval_schema` describes, and
    /// `exprs` read the results instead of hashing per predicate.
    hash_inputs: Vec<usize>,
    eval_schema: Arc<Schema>,
}

/// Multi-Dimiension partition rule. RFC [here](https://github.com/GreptimeTeam/greptimedb/blob/main/docs/rfcs/2024-02-21-multi-dimension-partition-rule/rfc.md)
///
/// This partition rule is defined by a set of simple expressions on the partition
/// key columns. Compare to RANGE partition, which can be considered as
/// single-dimension rule, this will evaluate expression on each column separately.
#[derive(Debug, Serialize, Deserialize)]
pub struct MultiDimPartitionRule {
    /// Allow list of which columns can be used for partitioning.
    partition_columns: Vec<String>,
    /// Name to index of `partition_columns`. Used for quick lookup.
    name_to_index: HashMap<String, usize>,
    /// Region number for each partition. This list has the same length as `exprs`
    /// (dispiting the default region).
    regions: Vec<RegionNumber>,
    /// Partition expressions.
    exprs: Vec<PartitionExpr>,
    /// Cache of physical expressions.
    #[serde(skip)]
    physical_expr_cache: RwLock<PhysicalExprCache>,
    /// Write-local routing context; not persisted. Deserialization defaults to
    /// [`PartitionEvalContext::FromPayload`].
    #[serde(skip)]
    eval_context: PartitionEvalContext,
    /// Hash inputs are not partition columns: omitted labels must not acquire defaults.
    #[serde(skip)]
    tsid_inputs: Option<(TsidHash, Vec<String>)>,
}

impl MultiDimPartitionRule {
    /// Create a new [`MultiDimPartitionRule`].
    ///
    /// If `check_exprs` is true, the function will check if the expressions are valid. This is
    /// required when constructing a new partition rule like `CREATE TABLE` or `ALTER TABLE`.
    pub fn try_new(
        partition_columns: Vec<String>,
        regions: Vec<RegionNumber>,
        exprs: Vec<PartitionExpr>,
        check_exprs: bool,
    ) -> Result<Self> {
        let name_to_index = partition_columns
            .iter()
            .enumerate()
            .map(|(i, name)| (name.clone(), i))
            .collect::<HashMap<_, _>>();

        let rule = Self {
            partition_columns,
            name_to_index,
            regions,
            exprs,
            physical_expr_cache: RwLock::new(None),
            eval_context: PartitionEvalContext::FromPayload,
            tsid_inputs: None,
        };

        if check_exprs {
            let checker = PartitionChecker::try_new(&rule)?;
            checker.check()?;
        }

        Ok(rule)
    }

    /// Attaches write-local table identity without changing persisted partition expressions.
    pub(crate) fn with_eval_context(mut self, context: PartitionEvalContext) -> Self {
        self.eval_context = context;
        self
    }

    pub(crate) fn references_tsid(&self) -> bool {
        self.name_to_index
            .contains_key(DATA_SCHEMA_TSID_COLUMN_NAME)
    }

    pub(crate) fn set_tsid_inputs<'a>(
        &mut self,
        hash: TsidHash,
        tags: impl Iterator<Item = &'a String>,
    ) {
        let mut tags = tags.cloned().collect::<Vec<_>>();
        tags.sort_unstable();
        self.tsid_inputs = Some((hash, tags));
    }

    pub(crate) fn tsid_tags(&self) -> &[String] {
        self.tsid_inputs.as_ref().map_or(&[], |(_, tags)| tags)
    }

    pub fn exprs(&self) -> &[PartitionExpr] {
        &self.exprs
    }

    fn find_region(&self, values: &[Value]) -> Result<RegionNumber> {
        ensure!(
            values.len() == self.partition_columns.len(),
            error::RegionKeysSizeSnafu {
                expect: self.partition_columns.len(),
                actual: values.len(),
            }
        );

        match self.eval_context {
            PartitionEvalContext::FromPayload => self.find_region_from_payload(values),
            PartitionEvalContext::WithTableId { .. } => self.find_region_with_context(values),
        }
    }

    fn evaluate_expr(&self, expr: &PartitionExpr, values: &[Value]) -> Result<bool> {
        match (expr.lhs.as_ref(), expr.rhs.as_ref()) {
            (Operand::Column(name), Operand::Value(r)) => {
                let index = self
                    .name_to_index
                    .get(name)
                    .context(UndefinedColumnSnafu { column: name })?;
                let l = &values[*index];
                Self::perform_op(l, &expr.op, r)
            }
            (Operand::Value(l), Operand::Column(name)) => {
                let index = self
                    .name_to_index
                    .get(name)
                    .context(UndefinedColumnSnafu { column: name })?;
                let r = &values[*index];
                Self::perform_op(l, &expr.op, r)
            }
            (Operand::IcebergHash(hash), Operand::Value(r)) => {
                let l = self.evaluate_hash(hash, values)?;
                Self::perform_op(&l, &expr.op, r)
            }
            (Operand::Value(l), Operand::IcebergHash(hash)) => {
                let r = self.evaluate_hash(hash, values)?;
                Self::perform_op(l, &expr.op, &r)
            }
            (Operand::Expr(lhs), Operand::Expr(rhs)) => {
                let lhs = self.evaluate_expr(lhs, values)?;
                let rhs = self.evaluate_expr(rhs, values)?;
                match expr.op {
                    RestrictedOp::And => Ok(lhs && rhs),
                    RestrictedOp::Or => Ok(lhs || rhs),
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
    }

    fn evaluate_hash(&self, hash: &IcebergHash, values: &[Value]) -> Result<Value> {
        let column = hash.column();
        let index = self
            .name_to_index
            .get(column)
            .context(UndefinedColumnSnafu { column })?;
        IcebergHash::evaluate_value(&values[*index])
    }

    fn perform_op(lhs: &Value, op: &RestrictedOp, rhs: &Value) -> Result<bool> {
        let result = match op {
            RestrictedOp::Eq => lhs.eq(rhs),
            RestrictedOp::NotEq => lhs.ne(rhs),
            RestrictedOp::Lt => lhs.partial_cmp(rhs) == Some(Ordering::Less),
            RestrictedOp::LtEq => {
                let result = lhs.partial_cmp(rhs);
                result == Some(Ordering::Less) || result == Some(Ordering::Equal)
            }
            RestrictedOp::Gt => lhs.partial_cmp(rhs) == Some(Ordering::Greater),
            RestrictedOp::GtEq => {
                let result = lhs.partial_cmp(rhs);
                result == Some(Ordering::Greater) || result == Some(Ordering::Equal)
            }
            RestrictedOp::And | RestrictedOp::Or => unreachable!(),
        };

        Ok(result)
    }

    pub fn row_at(&self, cols: &[VectorRef], index: usize, row: &mut [Value]) -> Result<()> {
        for (col_idx, col) in cols.iter().enumerate() {
            row[col_idx] = col.get(index);
        }
        Ok(())
    }

    pub fn record_batch_to_cols(&self, record_batch: &RecordBatch) -> Result<Vec<VectorRef>> {
        self.partition_columns
            .iter()
            .map(|col_name| {
                record_batch
                    .column_by_name(col_name)
                    .context(UndefinedColumnSnafu { column: col_name })
                    .and_then(|array| {
                        Helper::try_into_vector(array).context(error::ConvertToVectorSnafu)
                    })
            })
            .collect::<Result<Vec<_>>>()
    }

    pub fn split_record_batch_naive(
        &self,
        record_batch: &RecordBatch,
    ) -> Result<HashMap<RegionNumber, BooleanArray>> {
        let num_rows = record_batch.num_rows();

        let mut result = self
            .regions
            .iter()
            .map(|region| {
                let mut builder = BooleanBufferBuilder::new(num_rows);
                builder.append_n(num_rows, false);
                (*region, builder)
            })
            .collect::<HashMap<_, _>>();

        let cols = self.record_batch_to_cols(record_batch)?;
        let mut current_row = vec![Value::Null; self.partition_columns.len()];
        for row_idx in 0..num_rows {
            self.row_at(&cols, row_idx, &mut current_row)?;
            let current_region = self.find_region(&current_row)?;
            let region_mask = result
                .get_mut(&current_region)
                .unwrap_or_else(|| panic!("Region {} must be initialized", current_region));
            region_mask.set_bit(row_idx, true);
        }

        Ok(result
            .into_iter()
            .map(|(region, mut mask)| (region, BooleanArray::new(mask.finish(), None)))
            .collect())
    }

    pub fn split_record_batch(
        &self,
        record_batch: &RecordBatch,
    ) -> Result<HashMap<RegionNumber, RegionMask>> {
        self.split_with_tsids(record_batch, None)
    }

    /// Uses trusted, row-aligned identities computed by the metric writer instead
    /// of accepting an internal column supplied by the client.
    pub fn split_with_tsids(
        &self,
        record_batch: &RecordBatch,
        tsids: Option<UInt64Array>,
    ) -> Result<HashMap<RegionNumber, RegionMask>> {
        let routing_batch = self.build_routing_batch(record_batch, tsids)?;
        let record_batch = routing_batch.as_ref().unwrap_or(record_batch);
        let num_rows = record_batch.num_rows();
        if self.regions.len() == 1 {
            return Ok([(
                self.regions[0],
                RegionMask::from(BooleanArray::from(vec![true; num_rows])),
            )]
            .into_iter()
            .collect());
        }
        let physical_exprs = {
            let cache_read_guard = self.physical_expr_cache.read().unwrap();
            if let Some(cached) = cache_read_guard.as_ref()
                && &cached.input_schema == record_batch.schema_ref()
            {
                cached.clone()
            } else {
                drop(cache_read_guard); // Release the read lock before acquiring write lock

                let new_cache = Arc::new(self.plan_physical_exprs(record_batch.schema())?);
                let mut cache_write_guard = self.physical_expr_cache.write().unwrap();
                cache_write_guard.replace(new_cache.clone());
                new_cache
            }
        };

        let eval_batch;
        let record_batch = if physical_exprs.hash_inputs.is_empty() {
            record_batch
        } else {
            let mut columns = record_batch.columns().to_vec();
            for index in &physical_exprs.hash_inputs {
                columns.push(
                    IcebergHash::evaluate_array(record_batch.column(*index).as_ref())
                        .context(error::EvaluateRecordBatchSnafu)?,
                );
            }
            eval_batch = RecordBatch::try_new(physical_exprs.eval_schema.clone(), columns)
                .context(error::ComputeArrowKernelSnafu)?;
            &eval_batch
        };

        let mut result: HashMap<u32, RegionMask> = physical_exprs
            .exprs
            .iter()
            .zip(self.regions.iter())
            .filter_map(|(expr, region_num)| {
                let col_val = match expr
                    .evaluate(record_batch)
                    .context(error::EvaluateRecordBatchSnafu)
                {
                    Ok(array) => array,
                    Err(e) => {
                        return Some(Err(e));
                    }
                };
                let array = match columnar_value_to_boolean_array(col_val, num_rows) {
                    // A NULL result means the row is not in this region. Masks are merged
                    // with non-Kleene `or` below, where a NULL would drop the row.
                    Ok(array) if array.null_count() > 0 => prep_null_mask_filter(&array),
                    Ok(array) => array,
                    Err(e) => {
                        return Some(Err(e));
                    }
                };
                let selected_rows = array.true_count();
                if selected_rows == 0 {
                    // skip empty region in results.
                    return None;
                }
                Some(Ok((*region_num, RegionMask::new(array, selected_rows))))
            })
            .collect::<error::Result<_>>()?;

        let mut masks = result.values();
        let (mut selected, mut matched_rows) = match masks.next() {
            Some(mask) => (mask.array().clone(), mask.selected_rows()),
            None => (
                BooleanArray::new(BooleanBuffer::new_unset(num_rows), None),
                0,
            ),
        };
        for mask in masks {
            matched_rows += mask.selected_rows();
            selected = arrow::compute::kernels::boolean::or(&selected, mask.array())
                .context(error::ComputeArrowKernelSnafu)?;
        }

        // Before default routing, a double match raises the sum above the union size.
        ensure!(
            result.len() <= 1 || matched_rows == selected.true_count(),
            error::OverlappingPartitionRoutesSnafu
        );
        if matched_rows == num_rows {
            return Ok(result);
        }

        // find unselected rows and assign to default region
        let unselected = arrow::compute::kernels::boolean::not(&selected)
            .context(error::ComputeArrowKernelSnafu)?;
        match result.entry(DEFAULT_REGION) {
            Entry::Occupied(mut o) => {
                // merge default region with unselected rows.
                let default_region_mask = RegionMask::from(
                    arrow::compute::kernels::boolean::or(o.get().array(), &unselected)
                        .context(error::ComputeArrowKernelSnafu)?,
                );
                o.insert(default_region_mask);
            }
            Entry::Vacant(v) => {
                // default region has no rows, simply put all unselected rows to default region.
                v.insert(RegionMask::from(unselected));
            }
        }
        Ok(result)
    }

    /// Finds a region using the supplied scalar partition values.
    fn find_region_from_payload(&self, values: &[Value]) -> Result<RegionNumber> {
        for (region_index, expr) in self.exprs.iter().enumerate() {
            if self.evaluate_expr(expr, values)? {
                return Ok(self.regions[region_index]);
            }
        }

        // return the default region number
        Ok(DEFAULT_REGION)
    }

    /// Evaluates one row through the same context-aware batch path as bulk writes.
    fn find_region_with_context(&self, values: &[Value]) -> Result<RegionNumber> {
        // Scalar callers only supply partition slots, not the full logical row.
        for tag in self.tsid_tags() {
            ensure!(
                self.name_to_index.contains_key(tag),
                error::InvalidPartitionInputSnafu {
                    reason: format!("Scalar routing cannot derive __tsid without tag '{tag}'")
                }
            );
        }
        let mut fields = Vec::new();
        let mut arrays = Vec::new();
        for (name, value) in self.partition_columns.iter().zip(values) {
            if is_metric_engine_internal_column(name) {
                continue;
            }
            let vector =
                Helper::try_from_row_into_vector(std::slice::from_ref(value), &value.data_type())
                    .context(error::ConvertToVectorSnafu)?;
            let array = vector.to_arrow_array();
            fields.push(Field::new(name, array.data_type().clone(), true));
            arrays.push(array);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .context(error::ComputeArrowKernelSnafu)?;
        let masks = self.split_record_batch(&batch)?;
        masks
            .into_iter()
            .find(|(_, mask)| !mask.select_none())
            .map(|(region, _)| region)
            .context(error::UnexpectedSnafu {
                err_msg: "No partition selected the row",
            })
    }

    /// Supplies contextual identity and missing payload inputs for complete expressions.
    /// Other partition columns remain in the batch, so mixed-column predicates use
    /// the same evaluator as predicates over table id alone.
    fn build_routing_batch(
        &self,
        record_batch: &RecordBatch,
        mut tsids: Option<UInt64Array>,
    ) -> Result<Option<RecordBatch>> {
        let PartitionEvalContext::WithTableId { table_id } = self.eval_context else {
            return Ok(None);
        };
        let needs_inputs = self.tsid_inputs.is_some()
            || self.partition_columns.iter().any(|name| {
                name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME
                    || record_batch.column_by_name(name).is_none()
            });
        if !needs_inputs {
            return Ok(None);
        }

        // Materialize only the routing input. The original write payload stays logical.
        let mut fields = Vec::with_capacity(record_batch.num_columns() + 1);
        let mut columns = Vec::with_capacity(record_batch.num_columns() + 1);
        for (field, column) in record_batch
            .schema()
            .fields()
            .iter()
            .zip(record_batch.columns())
        {
            if !is_metric_engine_internal_column(field.name()) {
                fields.push(field.clone());
                columns.push(column.clone());
            }
        }
        for name in &self.partition_columns {
            if name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME {
                fields.push(Arc::new(Field::new(name, ArrowDataType::UInt32, false)));
                columns.push(Arc::new(UInt32Array::from(vec![
                    table_id;
                    record_batch.num_rows()
                ])));
            } else if name == DATA_SCHEMA_TSID_COLUMN_NAME
                && let Some((hash, tags)) = &self.tsid_inputs
            {
                fields.push(Arc::new(Field::new(name, ArrowDataType::UInt64, false)));
                columns.push(Arc::new(tsids.take().unwrap_or_else(|| {
                    let mut resolved =
                        Vec::with_capacity(tags.len().min(record_batch.num_columns()));
                    resolved.extend(tags.iter().filter_map(|name| {
                        record_batch
                            .column_by_name(name)
                            .map(|array| (name.as_str(), array))
                    }));
                    compute_tsid_array(record_batch, resolved.iter().copied(), *hash)
                })));
            } else if record_batch.column_by_name(name).is_none() {
                // The manager validates these columns against the logical schema.
                // Omitted payload columns retain row routing's NULL semantics.
                fields.push(Arc::new(Field::new(name, ArrowDataType::Null, true)));
                columns.push(Arc::new(NullArray::new(record_batch.num_rows())));
            }
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map(Some)
            .context(error::ComputeArrowKernelSnafu)
    }

    fn plan_physical_exprs(&self, input_schema: Arc<Schema>) -> Result<PhysicalPartitionExprs> {
        let mut hashes = BTreeSet::new();
        for expr in &self.exprs {
            collect_hashes(expr, &mut hashes);
        }
        if hashes.is_empty() {
            let exprs = self
                .exprs
                .iter()
                .map(|e| e.try_as_physical_expr(&input_schema))
                .collect::<Result<Vec<_>>>()?;
            return Ok(PhysicalPartitionExprs {
                eval_schema: input_schema.clone(),
                input_schema,
                exprs,
                hash_inputs: vec![],
            });
        }

        let mut fields = input_schema.fields().to_vec();
        let mut hash_columns = HashMap::with_capacity(hashes.len());
        let mut hash_inputs = Vec::with_capacity(hashes.len());
        for hash in hashes {
            let index =
                input_schema
                    .index_of(hash.column())
                    .ok()
                    .context(UndefinedColumnSnafu {
                        column: hash.column(),
                    })?;
            let mut name = format!("__partition_hash_{}", hash_inputs.len());
            while input_schema.field_with_name(&name).is_ok() {
                name.push('_');
            }
            fields.push(Arc::new(Field::new(
                &name,
                IcebergHash::output_type().as_arrow_type(),
                true,
            )));
            hash_columns.insert(
                hash.to_logical_expr(),
                Expr::Column(datafusion_common::Column::from_name(name)),
            );
            hash_inputs.push(index);
        }
        let eval_schema = Arc::new(Schema::new(fields));

        let exprs = self
            .exprs
            .iter()
            .map(|expr| {
                let expr = expr
                    .try_as_logical_expr()?
                    .transform(|expr| {
                        Ok(match hash_columns.get(&expr) {
                            Some(column) => Transformed::yes(column.clone()),
                            None => Transformed::no(expr),
                        })
                    })
                    .context(error::CreatePhysicalExprSnafu)?
                    .data;
                debug_assert!(
                    !expr
                        .exists(|expr| Ok(matches!(expr, Expr::ScalarFunction(_))))
                        .unwrap(),
                    "iceberg_hash should read the precomputed columns: {expr}"
                );
                plan_physical_expr(expr, &eval_schema)
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(PhysicalPartitionExprs {
            input_schema,
            exprs,
            hash_inputs,
            eval_schema,
        })
    }
}

fn collect_hashes(expr: &PartitionExpr, hashes: &mut BTreeSet<IcebergHash>) {
    for operand in [expr.lhs(), expr.rhs()] {
        match operand {
            Operand::IcebergHash(hash) => {
                hashes.insert(hash.clone());
            }
            Operand::Expr(expr) => collect_hashes(expr, hashes),
            Operand::Column(_) | Operand::Value(_) => {}
        }
    }
}

fn columnar_value_to_boolean_array(
    col_val: ColumnarValue,
    num_rows: usize,
) -> Result<BooleanArray> {
    let column = col_val
        .into_array(num_rows)
        .context(error::EvaluateRecordBatchSnafu)?;
    let array = column
        .as_any()
        .downcast_ref::<BooleanArray>()
        .with_context(|| error::UnexpectedColumnTypeSnafu {
            data_type: column.data_type().clone(),
        })?;
    Ok(array.clone())
}

impl PartitionRule for MultiDimPartitionRule {
    fn eval_context(&self) -> PartitionEvalContext {
        self.eval_context
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn partition_columns(&self) -> &[String] {
        &self.partition_columns
    }

    fn find_region(&self, values: &[Value]) -> Result<RegionNumber> {
        self.find_region(values)
    }

    fn split_record_batch(
        &self,
        record_batch: &RecordBatch,
    ) -> Result<HashMap<RegionNumber, RegionMask>> {
        self.split_record_batch(record_batch)
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;
    use crate::error::{self, Error};
    use crate::expr::col;

    #[test]
    fn test_logical_tsid_routing() {
        use api::v1::helper::tag_column_schema;
        use api::v1::value::ValueData;
        use api::v1::{ColumnDataType, Row, Rows};
        use datatypes::arrow::array::{ArrayRef, StringArray};

        use crate::splitter::RowSplitter;

        for hash in TsidHash::ALL {
            let expected = hash.tsid_from_sorted_tags([("a", ""), ("z", "west")].into_iter());
            let mut rule = MultiDimPartitionRule::try_new(
                vec![
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME.into(),
                    DATA_SCHEMA_TSID_COLUMN_NAME.into(),
                ],
                vec![0, 1, 2],
                vec![
                    col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).lt(Value::UInt32(1029)),
                    col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                        .gt_eq(Value::UInt32(1029))
                        .and(col(DATA_SCHEMA_TSID_COLUMN_NAME).eq(Value::UInt64(expected))),
                    col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                        .gt_eq(Value::UInt32(1029))
                        .and(col(DATA_SCHEMA_TSID_COLUMN_NAME).not_eq(Value::UInt64(expected))),
                ],
                false,
            )
            .unwrap()
            .with_eval_context(PartitionEvalContext::WithTableId { table_id: 1029 });
            rule.set_tsid_inputs(
                hash,
                ["z".to_string(), "absent".to_string(), "a".to_string()].iter(),
            );
            assert_matches!(
                rule.find_region(&[Value::Null, Value::Null]),
                Err(error::Error::InvalidPartitionInput { .. })
            );
            let batch = RecordBatch::try_from_iter([
                (
                    "z",
                    Arc::new(StringArray::from(vec!["west", "west"])) as ArrayRef,
                ),
                (
                    "a",
                    Arc::new(StringArray::from(vec![Some(""), None])) as ArrayRef,
                ),
                (
                    DATA_SCHEMA_TSID_COLUMN_NAME,
                    Arc::new(UInt64Array::from(vec![0, expected])) as ArrayRef,
                ),
            ])
            .unwrap();
            let masks = rule.split_record_batch(&batch).unwrap();
            assert_eq!(masks[&1].array(), &BooleanArray::from(vec![true, false]));
            assert_eq!(masks[&2].array(), &BooleanArray::from(vec![false, true]));

            let rows = Rows {
                schema: ["z", "a"]
                    .map(|name| tag_column_schema(name, ColumnDataType::String))
                    .to_vec(),
                rows: [Some(""), None]
                    .map(|value| Row {
                        values: vec![
                            ValueData::StringValue("west".into()).into(),
                            value
                                .map(|v| ValueData::StringValue(v.into()).into())
                                .unwrap_or_default(),
                        ],
                    })
                    .to_vec(),
            };
            let splits = RowSplitter::new(Arc::new(rule))
                .split(rows.clone())
                .unwrap();
            for (i, row) in rows.rows.into_iter().enumerate() {
                assert_eq!(
                    splits[&(i as u32 + 1)],
                    Rows {
                        schema: rows.schema.clone(),
                        rows: vec![row]
                    }
                );
            }
        }
    }

    #[test]
    fn test_partition_eval_context() {
        use datatypes::arrow::array::Int32Array;

        use crate::splitter::RowSplitter;

        let column = || col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let hash = || Operand::IcebergHash(IcebergHash::new(DATA_SCHEMA_TABLE_ID_COLUMN_NAME));
        let hash_boundary = IcebergHash::evaluate_value(&Value::UInt32(1029)).unwrap();
        for exprs in [
            vec![
                column().lt(Value::Int64(1029)),
                column()
                    .gt_eq(Value::UInt64(1029))
                    .and(col("a").lt(Value::Int32(10))),
                column()
                    .gt_eq(Value::Int64(1029))
                    .and(col("a").gt_eq(Value::Int32(10))),
            ],
            vec![
                hash().lt(hash_boundary.clone()),
                hash()
                    .gt_eq(hash_boundary.clone())
                    .and(col("a").lt(Value::Int32(10))),
                hash()
                    .gt_eq(hash_boundary)
                    .and(col("a").gt_eq(Value::Int32(10))),
            ],
        ] {
            let rule = MultiDimPartitionRule::try_new(
                vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME.into(), "a".into()],
                vec![0, 1, 2],
                exprs,
                false,
            )
            .unwrap();
            let batch = RecordBatch::try_from_iter([
                (
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    Arc::new(UInt32Array::from(vec![1029, 1029])) as arrow::array::ArrayRef,
                ),
                (
                    "a",
                    Arc::new(Int32Array::from(vec![1, 20])) as arrow::array::ArrayRef,
                ),
            ])
            .unwrap();
            let ordinary = rule.split_record_batch(&batch).unwrap();
            let serialized = serde_json::to_string(&rule).unwrap();
            let rule = rule.with_eval_context(PartitionEvalContext::WithTableId { table_id: 1029 });
            assert_eq!(serde_json::to_string(&rule).unwrap(), serialized);
            let logical = rule
                .split_record_batch(&batch.project(&[1]).unwrap())
                .unwrap();
            for region in [1, 2] {
                assert_eq!(logical[&region].array(), ordinary[&region].array());
                assert_eq!(logical[&region].selected_rows(), 1);
            }
            assert_eq!(
                rule.find_region(&[Value::Null, Value::Int32(1)]).unwrap(),
                1
            );
            assert_eq!(
                rule.find_region(&[Value::UInt32(0), Value::Int32(20)])
                    .unwrap(),
                2
            );
            let spoofed = RecordBatch::try_from_iter([
                (
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    Arc::new(UInt32Array::from(vec![0, 0])) as arrow::array::ArrayRef,
                ),
                ("a", batch.column(1).clone()),
            ])
            .unwrap();
            let masks = rule.split_record_batch(&spoofed).unwrap();
            assert_eq!(masks[&1].array(), logical[&1].array());
            assert_eq!(masks[&2].array(), logical[&2].array());
            assert!(
                rule.split_record_batch(&batch.slice(0, 0))
                    .unwrap()
                    .values()
                    .all(|mask| mask.select_none())
            );
            let rows = api::v1::Rows {
                schema: vec![api::v1::helper::tag_column_schema(
                    "a",
                    api::v1::ColumnDataType::Int32,
                )],
                rows: vec![
                    api::v1::Row {
                        values: vec![api::v1::value::ValueData::I32Value(1).into()],
                    },
                    api::v1::Row {
                        values: vec![api::v1::value::ValueData::I32Value(20).into()],
                    },
                ],
            };
            let expected = rows.clone();
            let rule = Arc::new(rule);
            let missing = api::v1::Rows {
                schema: vec![],
                rows: vec![api::v1::Row { values: vec![] }],
            };
            let splits = RowSplitter::new(rule.clone())
                .split(missing.clone())
                .unwrap();
            // Partition comparisons order NULL before non-NULL values.
            assert_eq!(splits[&1], missing);
            let splits = RowSplitter::new(rule).split(rows).unwrap();
            assert_eq!(splits[&1].rows, vec![expected.rows[0].clone()]);
            assert_eq!(splits[&2].rows, vec![expected.rows[1].clone()]);
            assert_eq!(splits[&1].schema, expected.schema);
        }
    }

    #[test]
    fn test_find_region() {
        // PARTITION ON COLUMNS (b) (
        //     b < 'hz',
        //     b >= 'hz' AND b < 'sh',
        //     b >= 'sh'
        // )
        let rule = MultiDimPartitionRule::try_new(
            vec!["b".to_string()],
            vec![1, 2, 3],
            vec![
                PartitionExpr::new(
                    Operand::Column("b".to_string()),
                    RestrictedOp::Lt,
                    Operand::Value(datatypes::value::Value::String("hz".into())),
                ),
                PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("b".to_string()),
                        RestrictedOp::GtEq,
                        Operand::Value(datatypes::value::Value::String("hz".into())),
                    )),
                    RestrictedOp::And,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("b".to_string()),
                        RestrictedOp::Lt,
                        Operand::Value(datatypes::value::Value::String("sh".into())),
                    )),
                ),
                PartitionExpr::new(
                    Operand::Column("b".to_string()),
                    RestrictedOp::GtEq,
                    Operand::Value(datatypes::value::Value::String("sh".into())),
                ),
            ],
            true,
        )
        .unwrap();
        assert_matches!(
            rule.find_region(&["foo".into(), 1000_i32.into()]),
            Err(error::Error::RegionKeysSize {
                expect: 1,
                actual: 2,
                ..
            })
        );
        assert_matches!(rule.find_region(&["foo".into()]), Ok(1));
        assert_matches!(rule.find_region(&["bar".into()]), Ok(1));
        assert_matches!(rule.find_region(&["hz".into()]), Ok(2));
        assert_matches!(rule.find_region(&["hzz".into()]), Ok(2));
        assert_matches!(rule.find_region(&["sh".into()]), Ok(3));
        assert_matches!(rule.find_region(&["zzzz".into()]), Ok(3));
    }

    #[test]
    fn test_find_region_rejects_undeclared_column_on_lhs() {
        let rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string()],
            vec![1],
            vec![PartitionExpr::new(
                Operand::Column("rack".to_string()),
                RestrictedOp::Lt,
                Operand::Value(Value::String("n".into())),
            )],
            false,
        )
        .unwrap();

        assert_matches!(
            rule.find_region(&[Value::String("z".into())]),
            Err(Error::UndefinedColumn { column, .. }) if column == "rack"
        );
    }

    #[test]
    fn test_find_region_rejects_undeclared_column_on_rhs() {
        let rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string()],
            vec![1],
            vec![PartitionExpr::new(
                Operand::Value(Value::String("n".into())),
                RestrictedOp::Gt,
                Operand::Column("rack".to_string()),
            )],
            false,
        )
        .unwrap();

        assert_matches!(
            rule.find_region(&[Value::String("z".into())]),
            Err(Error::UndefinedColumn { column, .. }) if column == "rack"
        );
    }

    #[test]
    fn invalid_expr_case_1() {
        // PARTITION ON COLUMNS (b) (
        //     b <= b >= 'hz' AND b < 'sh',
        // )
        let rule = MultiDimPartitionRule::try_new(
            vec!["a".to_string(), "b".to_string()],
            vec![1],
            vec![PartitionExpr::new(
                Operand::Column("b".to_string()),
                RestrictedOp::LtEq,
                Operand::Expr(PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("b".to_string()),
                        RestrictedOp::GtEq,
                        Operand::Value(datatypes::value::Value::String("hz".into())),
                    )),
                    RestrictedOp::And,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("b".to_string()),
                        RestrictedOp::Lt,
                        Operand::Value(datatypes::value::Value::String("sh".into())),
                    )),
                )),
            )],
            true,
        );

        // check rule
        assert_matches!(rule.unwrap_err(), Error::InvalidExpr { .. });
    }

    #[test]
    fn invalid_expr_case_2() {
        // PARTITION ON COLUMNS (b) (
        //     b >= 'hz' AND 'sh',
        // )
        let rule = MultiDimPartitionRule::try_new(
            vec!["a".to_string(), "b".to_string()],
            vec![1],
            vec![PartitionExpr::new(
                Operand::Expr(PartitionExpr::new(
                    Operand::Column("b".to_string()),
                    RestrictedOp::GtEq,
                    Operand::Value(datatypes::value::Value::String("hz".into())),
                )),
                RestrictedOp::And,
                Operand::Value(datatypes::value::Value::String("sh".into())),
            )],
            true,
        );

        // check rule
        assert_matches!(rule.unwrap_err(), Error::InvalidExpr { .. });
    }

    /// ```ignore
    ///          │          │
    ///          │          │
    /// ─────────┼──────────┼────────────► b
    ///          │          │
    ///          │          │
    ///      b <= h     b >= s
    /// ```
    #[test]
    fn empty_expr_case_1() {
        // PARTITION ON COLUMNS (b) (
        //     b <= 'h',
        //     b >= 's'
        // )
        let rule = MultiDimPartitionRule::try_new(
            vec!["a".to_string(), "b".to_string()],
            vec![1, 2],
            vec![
                PartitionExpr::new(
                    Operand::Column("b".to_string()),
                    RestrictedOp::LtEq,
                    Operand::Value(datatypes::value::Value::String("h".into())),
                ),
                PartitionExpr::new(
                    Operand::Column("b".to_string()),
                    RestrictedOp::GtEq,
                    Operand::Value(datatypes::value::Value::String("s".into())),
                ),
            ],
            true,
        );

        // check rule
        assert_matches!(rule.unwrap_err(), Error::CheckpointNotCovered { .. });
    }

    /// ```
    ///     a
    ///     ▲
    ///     │                   ‖
    ///     │                   ‖
    /// 200 │         ┌─────────┤
    ///     │         │         │
    ///     │         │         │
    ///     │         │         │
    /// 100 │   ======┴─────────┘
    ///     │
    ///     └──────────────────────────►b
    ///              10          20
    /// ```
    #[test]
    fn empty_expr_case_2() {
        // PARTITION ON COLUMNS (b) (
        //     a >= 100 AND b <= 10  OR  a > 100 AND a <= 200 AND b <= 10  OR  a >= 200 AND b > 10 AND b <= 20  OR  a > 200 AND b <= 20
        //     a < 100 AND b <= 20  OR  a >= 100 AND b > 20
        // )
        let rule = MultiDimPartitionRule::try_new(
            vec!["a".to_string(), "b".to_string()],
            vec![1, 2],
            vec![
                PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            //  a >= 100 AND b <= 10
                            Operand::Expr(PartitionExpr::new(
                                Operand::Expr(PartitionExpr::new(
                                    Operand::Column("a".to_string()),
                                    RestrictedOp::GtEq,
                                    Operand::Value(datatypes::value::Value::Int64(100)),
                                )),
                                RestrictedOp::And,
                                Operand::Expr(PartitionExpr::new(
                                    Operand::Column("b".to_string()),
                                    RestrictedOp::LtEq,
                                    Operand::Value(datatypes::value::Value::Int64(10)),
                                )),
                            )),
                            RestrictedOp::Or,
                            // a > 100 AND a <= 200 AND b <= 10
                            Operand::Expr(PartitionExpr::new(
                                Operand::Expr(PartitionExpr::new(
                                    Operand::Expr(PartitionExpr::new(
                                        Operand::Column("a".to_string()),
                                        RestrictedOp::Gt,
                                        Operand::Value(datatypes::value::Value::Int64(100)),
                                    )),
                                    RestrictedOp::And,
                                    Operand::Expr(PartitionExpr::new(
                                        Operand::Column("a".to_string()),
                                        RestrictedOp::LtEq,
                                        Operand::Value(datatypes::value::Value::Int64(200)),
                                    )),
                                )),
                                RestrictedOp::And,
                                Operand::Expr(PartitionExpr::new(
                                    Operand::Column("b".to_string()),
                                    RestrictedOp::LtEq,
                                    Operand::Value(datatypes::value::Value::Int64(10)),
                                )),
                            )),
                        )),
                        RestrictedOp::Or,
                        // a >= 200 AND b > 10 AND b <= 20
                        Operand::Expr(PartitionExpr::new(
                            Operand::Expr(PartitionExpr::new(
                                Operand::Expr(PartitionExpr::new(
                                    Operand::Column("a".to_string()),
                                    RestrictedOp::GtEq,
                                    Operand::Value(datatypes::value::Value::Int64(200)),
                                )),
                                RestrictedOp::And,
                                Operand::Expr(PartitionExpr::new(
                                    Operand::Column("b".to_string()),
                                    RestrictedOp::Gt,
                                    Operand::Value(datatypes::value::Value::Int64(10)),
                                )),
                            )),
                            RestrictedOp::And,
                            Operand::Expr(PartitionExpr::new(
                                Operand::Column("b".to_string()),
                                RestrictedOp::LtEq,
                                Operand::Value(datatypes::value::Value::Int64(20)),
                            )),
                        )),
                    )),
                    RestrictedOp::Or,
                    // a > 200 AND b <= 20
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("a".to_string()),
                            RestrictedOp::Gt,
                            Operand::Value(datatypes::value::Value::Int64(200)),
                        )),
                        RestrictedOp::And,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("b".to_string()),
                            RestrictedOp::LtEq,
                            Operand::Value(datatypes::value::Value::Int64(20)),
                        )),
                    )),
                ),
                PartitionExpr::new(
                    // a < 100 AND b <= 20
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("a".to_string()),
                            RestrictedOp::Lt,
                            Operand::Value(datatypes::value::Value::Int64(100)),
                        )),
                        RestrictedOp::And,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("b".to_string()),
                            RestrictedOp::LtEq,
                            Operand::Value(datatypes::value::Value::Int64(20)),
                        )),
                    )),
                    RestrictedOp::Or,
                    // a >= 100 AND b > 20
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("a".to_string()),
                            RestrictedOp::GtEq,
                            Operand::Value(datatypes::value::Value::Int64(100)),
                        )),
                        RestrictedOp::And,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("b".to_string()),
                            RestrictedOp::GtEq,
                            Operand::Value(datatypes::value::Value::Int64(20)),
                        )),
                    )),
                ),
            ],
            true,
        );

        // check rule
        assert_matches!(rule.unwrap_err(), Error::CheckpointNotCovered { .. });
    }

    #[test]
    fn duplicate_expr_case_1() {
        // PARTITION ON COLUMNS (a) (
        //     a <= 20,
        //     a >= 10
        // )
        let rule = MultiDimPartitionRule::try_new(
            vec!["a".to_string(), "b".to_string()],
            vec![1, 2],
            vec![
                PartitionExpr::new(
                    Operand::Column("a".to_string()),
                    RestrictedOp::LtEq,
                    Operand::Value(datatypes::value::Value::Int64(20)),
                ),
                PartitionExpr::new(
                    Operand::Column("a".to_string()),
                    RestrictedOp::GtEq,
                    Operand::Value(datatypes::value::Value::Int64(10)),
                ),
            ],
            true,
        );

        // check rule
        assert_matches!(rule.unwrap_err(), Error::CheckpointOverlapped { .. });
    }

    #[test]
    fn duplicate_expr_case_2() {
        // PARTITION ON COLUMNS (a) (
        //     a != 20,
        //     a <= 20,
        //     a > 20,
        // )
        let rule = MultiDimPartitionRule::try_new(
            vec!["a".to_string(), "b".to_string()],
            vec![1, 2],
            vec![
                PartitionExpr::new(
                    Operand::Column("a".to_string()),
                    RestrictedOp::NotEq,
                    Operand::Value(datatypes::value::Value::Int64(20)),
                ),
                PartitionExpr::new(
                    Operand::Column("a".to_string()),
                    RestrictedOp::LtEq,
                    Operand::Value(datatypes::value::Value::Int64(20)),
                ),
                PartitionExpr::new(
                    Operand::Column("a".to_string()),
                    RestrictedOp::Gt,
                    Operand::Value(datatypes::value::Value::Int64(20)),
                ),
            ],
            true,
        );

        // check rule
        assert_matches!(rule.unwrap_err(), Error::CheckpointOverlapped { .. });
    }

    /// ```ignore
    /// value
    ///                                 │
    ///                                 │
    ///    value=10 --------------------│
    ///                                 │
    /// ────────────────────────────────┼──► host
    ///                                 │
    ///                             host=server10
    /// ```
    #[test]
    fn test_partial_divided() {
        let _rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string(), "value".to_string()],
            vec![0, 1, 2, 3],
            vec![
                col("host")
                    .lt(Value::String("server10".into()))
                    .and(col("value").lt(Value::Int64(10))),
                col("host")
                    .lt(Value::String("server10".into()))
                    .and(col("value").gt_eq(Value::Int64(10))),
                col("host").gt_eq(Value::String("server10".into())),
            ],
            true,
        )
        .unwrap();
    }
}

#[cfg(test)]
mod test_split_record_batch {
    use std::sync::Arc;

    use common_time::timestamp::Timestamp;
    use datafusion_common::ScalarValue;
    use datatypes::arrow::array::{Int64Array, StringArray, TimestampNanosecondArray};
    use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datatypes::arrow::record_batch::RecordBatch;
    use rand::Rng;

    use super::*;
    use crate::expr::{Operand, col};

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("host", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn generate_random_record_batch(num_rows: usize) -> RecordBatch {
        let schema = test_schema();
        let mut rng = rand::thread_rng();
        let mut host_array = Vec::with_capacity(num_rows);
        let mut value_array = Vec::with_capacity(num_rows);
        for _ in 0..num_rows {
            host_array.push(format!("server{}", rng.gen_range(0..20)));
            value_array.push(rng.gen_range(0..20));
        }
        let host_array = StringArray::from(host_array);
        let value_array = Int64Array::from(value_array);
        RecordBatch::try_new(schema, vec![Arc::new(host_array), Arc::new(value_array)]).unwrap()
    }

    #[test]
    fn test_split_record_batch_rejects_overlapping_routes() {
        use common_error::ext::{ErrorExt, RetryHint};
        use common_error::status_code::StatusCode;
        use datatypes::arrow::array::ArrayRef;

        let rule = MultiDimPartitionRule::try_new(
            vec!["id".to_string()],
            vec![1, 2, 0],
            vec![
                col("id").lt_eq(Value::UInt32(10)),
                col("id")
                    .gt_eq(Value::UInt32(10))
                    .and(col("id").lt(Value::UInt32(20))),
            ],
            false,
        )
        .unwrap();
        let batch = |ids: &[u32]| {
            RecordBatch::try_from_iter([(
                "id",
                Arc::new(UInt32Array::from_iter_values(ids.iter().copied())) as ArrayRef,
            )])
            .unwrap()
        };

        // A gap can cancel a double match when counting rows before default routing.
        for ids in [&[10][..], &[9, 10, 11, 20]] {
            let Err(err) = rule.split_record_batch(&batch(ids)) else {
                panic!("overlapping routes must not duplicate rows")
            };
            assert_eq!(err.status_code(), StatusCode::RegionNotReady);
            assert_eq!(err.retry_hint(), RetryHint::RetryAfterRouteRefresh);
        }
        let masks = rule.split_record_batch(&batch(&[9, 11, 20])).unwrap();
        assert_eq!(masks.len(), 3);
        for (row, region) in [1, 2, 0].into_iter().enumerate() {
            assert_eq!(masks[&region].selected_rows(), 1);
            assert!(masks[&region].array().value(row));
        }
    }

    #[test]
    fn test_split_record_batch_by_one_column() {
        // Create a simple MultiDimPartitionRule
        let rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string(), "value".to_string()],
            vec![0, 1],
            vec![
                col("host").lt(Value::String("server1".into())),
                col("host").gt_eq(Value::String("server1".into())),
            ],
            true,
        )
        .unwrap();

        let batch = generate_random_record_batch(1000);
        // Split the batch
        let result = rule.split_record_batch(&batch).unwrap();
        let expected = rule.split_record_batch_naive(&batch).unwrap();
        assert_eq!(result.len(), expected.len());
        for (region, value) in &result {
            assert_eq!(
                value.array(),
                expected.get(region).unwrap(),
                "failed on region: {}",
                region
            );
        }
    }

    #[test]
    fn test_split_record_batch_widened_time_index_unit_with_hash() {
        // The precomputed-hash path must coerce millisecond bounds against a
        // nanosecond time index too.
        let bound = Value::from(Timestamp::new_millisecond(1_000));
        let hash = Operand::IcebergHash(IcebergHash::new("host"));
        let exprs = [
            (
                col("ts").lt(bound.clone()),
                hash.clone().lt(Value::Int32(0)),
            ),
            (
                col("ts").lt(bound.clone()),
                hash.clone().gt_eq(Value::Int32(0)),
            ),
            (
                col("ts").gt_eq(bound.clone()),
                hash.clone().lt(Value::Int32(0)),
            ),
            (col("ts").gt_eq(bound), hash.gt_eq(Value::Int32(0))),
        ]
        .into_iter()
        .map(|(ts, hash)| ts.and(hash))
        .collect();
        let rule = MultiDimPartitionRule::try_new(
            vec!["ts".to_string(), "host".to_string()],
            vec![1, 2, 3, 4],
            exprs,
            true,
        )
        .unwrap();

        let hosts = ["a", "b", "c", "server42"];
        let mut ts = vec![];
        let mut host = vec![];
        for nanos in [500_000_000, 2_000_000_000] {
            for h in hosts {
                ts.push(nanos);
                host.push(h);
            }
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
            Field::new("host", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampNanosecondArray::from(ts)),
                Arc::new(StringArray::from(host)),
            ],
        )
        .unwrap();

        let expected = rule.split_record_batch_naive(&batch).unwrap();
        let result = rule.split_record_batch(&batch).unwrap();
        for (region, expected) in expected {
            let actual = result
                .get(&region)
                .map(|mask| mask.array().clone())
                .unwrap_or_else(|| BooleanArray::from(vec![false; batch.num_rows()]));
            assert_eq!(actual, expected, "region {region}");
        }
    }

    #[test]
    fn test_split_record_batch_widened_time_index_unit() {
        // https://github.com/GreptimeTeam/greptimedb/issues/9747
        // The partition bounds keep the unit they were created with (millisecond)
        // after the time index column is widened to nanosecond, so the batch
        // schema and the bound values mix timestamp units.
        let bound = Value::from(Timestamp::new_millisecond(1_000));
        let rule = MultiDimPartitionRule::try_new(
            vec!["ts".to_string()],
            vec![0, 1],
            vec![col("ts").lt(bound.clone()), col("ts").gt_eq(bound)],
            true,
        )
        .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                500_000_000,
                2_000_000_000,
            ]))],
        )
        .unwrap();

        // 500_000_000ns < 1000ms and 2_000_000_000ns >= 1000ms: one row per region.
        let expected = rule.split_record_batch_naive(&batch).unwrap();
        assert_eq!(expected.len(), 2);
        let result = rule.split_record_batch(&batch).unwrap();
        assert_eq!(result.len(), expected.len());
        for (region, value) in &result {
            assert_eq!(value.array(), expected.get(region).unwrap());
        }
    }

    #[test]
    fn test_split_record_batch_empty() {
        // Create a simple MultiDimPartitionRule
        let rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string()],
            vec![1],
            vec![
                col("host").lt(Value::String("server1".into())),
                col("host").gt_eq(Value::String("server1".into())),
            ],
            true,
        )
        .unwrap();

        let schema = test_schema();
        let host_array = StringArray::from(Vec::<&str>::new());
        let value_array = Int64Array::from(Vec::<i64>::new());
        let batch = RecordBatch::try_new(schema, vec![Arc::new(host_array), Arc::new(value_array)])
            .unwrap();

        let result = rule.split_record_batch(&batch).unwrap();
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn test_split_record_batch_by_two_columns() {
        let rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string(), "value".to_string()],
            vec![0, 1, 2, 3],
            vec![
                col("host")
                    .lt(Value::String("server10".into()))
                    .and(col("value").lt(Value::Int64(10))),
                col("host")
                    .lt(Value::String("server10".into()))
                    .and(col("value").gt_eq(Value::Int64(10))),
                col("host")
                    .gt_eq(Value::String("server10".into()))
                    .and(col("value").lt(Value::Int64(10))),
                col("host")
                    .gt_eq(Value::String("server10".into()))
                    .and(col("value").gt_eq(Value::Int64(10))),
            ],
            true,
        )
        .unwrap();

        let batch = generate_random_record_batch(1000);
        let result = rule.split_record_batch(&batch).unwrap();
        let expected = rule.split_record_batch_naive(&batch).unwrap();
        assert_eq!(result.len(), expected.len());
        for (region, value) in &result {
            assert_eq!(value.array(), expected.get(region).unwrap());
        }
    }

    #[test]
    fn test_all_rows_selected() {
        // Test the fast path where all rows are selected by some partition
        let rule = MultiDimPartitionRule::try_new(
            vec!["value".to_string()],
            vec![1, 2],
            vec![
                col("value").lt(Value::Int64(30)),
                col("value").gt_eq(Value::Int64(30)),
            ],
            true,
        )
        .unwrap();

        let schema = test_schema();
        let host_array = StringArray::from(vec!["server1", "server2", "server3", "server4"]);
        let value_array = Int64Array::from(vec![10, 20, 30, 40]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(host_array), Arc::new(value_array)])
            .unwrap();

        let result = rule.split_record_batch(&batch).unwrap();

        // Check that we have 2 regions and no default region
        assert_eq!(result.len(), 2);
        assert!(result.contains_key(&1));
        assert!(result.contains_key(&2));

        // Verify each region has the correct number of rows
        assert_eq!(result.get(&1).unwrap().selected_rows(), 2); // values < 30
        assert_eq!(result.get(&2).unwrap().selected_rows(), 2); // values >= 30
    }

    #[test]
    fn test_split_record_batch_with_scalar_predicate() {
        // Ensure split handles conjunctive/disjunctive predicates on the same column.
        let rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string()],
            vec![0, 1],
            vec![
                PartitionExpr::new(
                    Operand::Column("host".to_string()),
                    RestrictedOp::Lt,
                    Operand::Value(Value::String("never_happen_1".into())),
                ),
                PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("host".to_string()),
                        RestrictedOp::GtEq,
                        Operand::Value(Value::String("never_happen_1".into())),
                    )),
                    RestrictedOp::And,
                    Operand::Value(Value::Boolean(false)),
                ),
            ],
            false,
        )
        .unwrap();

        let batch = generate_random_record_batch(8);
        let result = rule.split_record_batch(&batch).unwrap();

        assert_eq!(result.len(), 1);
        assert!(result.contains_key(&0));

        let total_rows = result.get(&0).unwrap().selected_rows();
        assert_eq!(total_rows, batch.num_rows());
    }

    #[test]
    fn test_hash_partition_batch_matches_row() {
        use datatypes::arrow::array::{Array, StringDictionaryBuilder, UInt64Array};
        use datatypes::arrow::datatypes::{DataType, Field, UInt32Type};

        let host_hash = Operand::IcebergHash(IcebergHash::new("host"));
        let tenant_hash = Operand::IcebergHash(IcebergHash::new("tenant"));
        let exprs = [
            host_hash
                .clone()
                .lt(Value::Int32(0))
                .and(col("tenant").lt(Value::UInt64(100))),
            host_hash
                .clone()
                .lt(Value::Int32(0))
                .and(col("tenant").gt_eq(Value::UInt64(100))),
            host_hash
                .clone()
                .gt_eq(Value::Int32(0))
                .and(tenant_hash.clone().lt(Value::Int32(0))),
            host_hash
                .gt_eq(Value::Int32(0))
                .and(tenant_hash.gt_eq(Value::Int32(0))),
        ]
        .iter()
        .map(|expr| {
            PartitionExpr::from_json_str(&expr.as_json_str().unwrap())
                .unwrap()
                .unwrap()
        })
        .collect();
        let rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string(), "tenant".to_string()],
            vec![1, 2, 3, 4],
            exprs,
            true,
        )
        .unwrap();

        let hosts = [
            None,
            Some(""),
            Some("a"),
            Some("b"),
            Some("中🙂"),
            Some("server42"),
        ];
        let tenants = [None, Some(0), Some(99), Some(100), Some(u64::MAX)];
        let mut host_builder = StringDictionaryBuilder::<UInt32Type>::new();
        let mut tenant_values = vec![];
        for host in hosts {
            for tenant in tenants {
                host_builder.append_option(host);
                tenant_values.push(tenant);
            }
        }
        let host_array = Arc::new(host_builder.finish());
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("host", host_array.data_type().clone(), true),
                Field::new("tenant", DataType::UInt64, true),
            ])),
            vec![host_array, Arc::new(UInt64Array::from(tenant_values))],
        )
        .unwrap();

        let by_row = rule.split_record_batch_naive(&batch).unwrap();
        let by_batch = rule.split_record_batch(&batch).unwrap();
        assert!(!by_batch.contains_key(&DEFAULT_REGION));
        for (region, expected) in by_row {
            let actual = by_batch
                .get(&region)
                .map(|mask| mask.array().clone())
                .unwrap_or_else(|| BooleanArray::from(vec![false; batch.num_rows()]));
            assert_eq!(actual, expected, "region {region}");
        }
    }

    #[test]
    fn test_comparison_batch_matches_row() {
        use datatypes::arrow::array::Array;
        use datatypes::arrow::datatypes::{DataType, Field};

        let inputs = [None, Some(4), Some(5), Some(6)];
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(inputs.to_vec()))],
        )
        .unwrap();
        let mut mismatches = vec![];
        for op in [
            RestrictedOp::Eq,
            RestrictedOp::NotEq,
            RestrictedOp::Lt,
            RestrictedOp::LtEq,
            RestrictedOp::Gt,
            RestrictedOp::GtEq,
        ] {
            for bound in [Value::Null, Value::Int64(5)] {
                // Both operand orders, since a rule restored without canonicalization may
                // keep the literal on the left.
                for expr in [
                    PartitionExpr::new(col("a"), op.clone(), bound.clone().into()),
                    PartitionExpr {
                        lhs: Box::new(bound.clone().into()),
                        op: op.clone(),
                        rhs: Box::new(col("a")),
                    },
                ] {
                    let rule = MultiDimPartitionRule::try_new(
                        vec!["a".to_string()],
                        vec![1],
                        vec![expr.clone()],
                        false,
                    )
                    .unwrap();
                    let by_batch = match expr
                        .try_as_physical_expr(batch.schema_ref())
                        .unwrap()
                        .evaluate(&batch)
                    {
                        Ok(by_batch) => {
                            columnar_value_to_boolean_array(by_batch, batch.num_rows()).unwrap()
                        }
                        Err(err) => {
                            mismatches.push(format!("{expr}: batch error {err}"));
                            continue;
                        }
                    };
                    for (row, input) in inputs.iter().enumerate() {
                        let value = input.map_or(Value::Null, Value::Int64);
                        let by_row = rule.evaluate_expr(&expr, &[value]).unwrap();
                        let by_batch = by_batch.is_valid(row) && by_batch.value(row);
                        if by_row != by_batch {
                            mismatches.push(format!(
                                "{expr} with a = {input:?}: row {by_row}, batch {by_batch}"
                            ));
                        }
                    }
                }
            }
        }
        assert!(mismatches.is_empty(), "{mismatches:#?}");
    }

    #[test]
    fn test_split_null_rows_match_row_routing() {
        use datatypes::arrow::datatypes::{DataType, Field};

        let rule = MultiDimPartitionRule::try_new(
            vec!["host".to_string()],
            vec![0, 1],
            vec![
                col("host").not_eq(Value::from("a")),
                col("host").eq(Value::from("a")),
            ],
            true,
        )
        .unwrap();
        for hosts in [vec![Some("a"), None, Some("z")], vec![Some("a"), None]] {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("host", DataType::Utf8, true)])),
                vec![Arc::new(StringArray::from(hosts.clone()))],
            )
            .unwrap();
            let by_row = rule.split_record_batch_naive(&batch).unwrap();
            let by_batch = rule.split_record_batch(&batch).unwrap();
            for (region, expected) in by_row {
                let actual = by_batch
                    .get(&region)
                    .map(|mask| mask.array().clone())
                    .unwrap_or_else(|| BooleanArray::from(vec![false; batch.num_rows()]));
                assert_eq!(actual, expected, "{hosts:?}, region {region}");
            }
        }
    }

    #[test]
    fn test_columnar_value_to_boolean_array_scalar_false() {
        let result = columnar_value_to_boolean_array(
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))),
            4,
        )
        .unwrap();
        assert_eq!(result.len(), 4);
        assert_eq!(result.true_count(), 0);
    }

    #[test]
    fn test_columnar_value_to_boolean_array_scalar_true() {
        let result = columnar_value_to_boolean_array(
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
            4,
        )
        .unwrap();
        assert_eq!(result.len(), 4);
        assert_eq!(result.true_count(), 4);
    }
}
