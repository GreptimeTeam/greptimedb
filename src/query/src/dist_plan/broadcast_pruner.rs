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

//! Join-aware region pruning for a materialized broadcast join.
//!
//! A [`MaterializeBroadcastJoin`] ships its build side to every probe region, so the selected probe
//! regions decide which rows can reach the join. [`BroadcastPruner`] reads the build side's join
//! key values once the frontend materialized them, and keeps only the probe regions whose
//! partition rule can hold a probe row matching one of them.
//!
//! It only narrows the partitions that the caller resolved from a complete, current read route of
//! the probe table, and it keeps that whole route instead of guessing: an outer or null-equal
//! join, a key that is not one bare column per side of the same type, a probe key that is not the
//! partition column of the table's own scan, an unsupported key set, a build column that does not
//! match the data slot, and a build value that no partition rule matches (the write path routes
//! such a row to region 0) all leave the region set untouched.
//!
//! [`MaterializeBroadcastJoin`]: crate::dist_plan::MaterializeBroadcastJoin

use std::collections::HashSet;

use ahash::HashMap;
use arrow::record_batch::RecordBatch;
use common_telemetry::debug;
use datafusion::datasource::DefaultTableSource;
use datafusion_common::{Column, NullEquality};
use datafusion_expr::{Expr, Join, JoinConstraint, JoinType, LogicalPlan};
use datatypes::data_type::DataType as _;
use datatypes::prelude::ConcreteDataType;
use datatypes::value::{Value, ValueRef};
use datatypes::vectors::Helper;
use partition::expr::{Operand, PartitionExpr, RestrictedOp};
use partition::function::IcebergHash;
use partition::manager::PartitionInfo;
use store_api::storage::RegionId;
use table::metadata::TableInfo;
use table::table::adapter::DfTableProviderAdapter;

use crate::dist_plan::MaterializedInput;
use crate::dist_plan::region_pruner::ConstraintPruner;

/// The most distinct build keys listed for rules without a range index.
///
/// The constraint pruner tests every listed value against every region of the route, so the list
/// bounds the frontend work; a wider key set keeps the whole route.
const MAX_EXACT_VALUES: usize = 32;

/// The longest build key that the pruner lists, in bytes.
const MAX_KEY_BYTES: usize = 256;

/// Prunes the probe regions of a materialized broadcast join from the build side's key values.
#[derive(Debug)]
pub(crate) struct BroadcastPruner {
    /// The read partitions of the probe table's route.
    partitions: Vec<PartitionInfo>,
    /// The declared type of every partition column of the probe table.
    column_datatypes: HashMap<String, ConcreteDataType>,
    /// The join key that restricts the probe regions.
    key: PruneKey,
}

impl BroadcastPruner {
    /// Builds a pruner for the remote join `remote` over `table`'s read `partitions`, or returns
    /// `None` when the shape of the join or of its route does not support pruning.
    ///
    /// `remote` is the join template the regions run: its left input is the data slot that the
    /// frontend binds the build side into, and its right input is the probe fragment, a plan over
    /// the scan of `table` alone.
    pub(crate) fn try_new(
        remote: &LogicalPlan,
        table: &TableInfo,
        partitions: &[PartitionInfo],
    ) -> Option<Self> {
        // The template may keep the projection that restores its output order above the join.
        let plan = match remote {
            LogicalPlan::Projection(projection) => projection.input.as_ref(),
            plan => plan,
        };
        let LogicalPlan::Join(join) = plan else {
            return None;
        };
        // Only an `INNER` join of `NullEqualsNothing` drops every row without a partner: an outer
        // variant keeps the rows of its preserved side, and `NullEqualsNull` joins the `NULL` keys
        // that no rule places.
        if join.join_type != JoinType::Inner
            || join.null_equality != NullEquality::NullEqualsNothing
            || join.null_aware
            || join.join_constraint != JoinConstraint::On
            || join.on.is_empty()
            || partitions.is_empty()
        {
            return None;
        }
        // The regions run the join with the build side bound into its left input.
        if !matches!(join.left.as_ref(), LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<MaterializedInput>())
        {
            return None;
        }
        // A rule must be parsed and may only name columns of this table: the constraint pruner
        // normalizes the key literal against the declared type of its column.
        let mut partition_columns = HashSet::new();
        for partition in partitions {
            partition
                .partition_expr
                .as_deref()?
                .collect_column_names(&mut partition_columns);
        }
        let mut column_datatypes = HashMap::default();
        for column in &partition_columns {
            let schema = table.meta.schema.column_schema_by_name(column)?;
            column_datatypes.insert(column.clone(), schema.data_type.clone());
        }
        let key = join.on.iter().find_map(|(build, probe)| {
            resolve_key(join, build, probe, table, &partition_columns)
        })?;
        Some(Self {
            partitions: partitions.to_vec(),
            column_datatypes,
            key,
        })
    }

    /// Returns the probe regions that can hold a probe row matching the build side in `batches`,
    /// or `None` when the build side does not bound them.
    pub(crate) fn prune(&self, batches: &[RecordBatch]) -> Option<HashSet<RegionId>> {
        if let Some((dimension, ranges)) = ProbeRange::index(&self.partitions, &self.key) {
            let mut regions = HashSet::new();
            for batch in batches {
                let vector = self.key.vector(batch)?;
                for row in 0..vector.len() {
                    if vector.is_null(row) {
                        continue;
                    }
                    let value = vector.get_ref(row);
                    let value = if matches!(dimension, Operand::IcebergHash(_)) {
                        // An omitted column may be routed as NULL before a default is applied.
                        // Keep that route only once we know the build has a non-null key.
                        if regions.is_empty() {
                            let first = ranges.first()?;
                            if first.lower.is_some() {
                                return None;
                            }
                            regions.insert(first.id);
                        }
                        match value {
                            ValueRef::String(text) => {
                                ValueRef::Int32(IcebergHash::evaluate_str(text))
                            }
                            _ => match IcebergHash::evaluate_value(&Value::from(value)).ok()? {
                                Value::Int32(hash) => ValueRef::Int32(hash),
                                _ => return None,
                            },
                        }
                    } else {
                        value
                    };
                    let index = ranges.partition_point(|range| {
                        range.upper.is_some_and(|end| end.as_value_ref() <= value)
                    });
                    // A key past the last interval or in a gap may route to region zero.
                    let range = ranges.get(index)?;
                    if range
                        .lower
                        .is_some_and(|start| start.as_value_ref() > value)
                    {
                        return None;
                    }
                    regions.insert(range.id);
                    if regions.len() == ranges.len() {
                        return Some(regions);
                    }
                }
            }
            return Some(regions);
        }
        let values = self.key.values(batches)?;
        // Without a non-NULL key the join has no row at all, whatever the probe side holds.
        if values.is_empty() {
            return Some(HashSet::new());
        }
        let mut regions = HashSet::new();
        for value in &values {
            let candidates = self.value_candidates(value)?;
            // A row that no rule matches is written to region 0, which `partitions` may hold: then
            // nothing is proven about the rows of this key.
            if candidates.is_empty() {
                return None;
            }
            regions.extend(candidates);
        }
        debug!(
            "Broadcast join pruning: {} -> {} regions",
            self.partitions.len(),
            regions.len()
        );
        Some(regions)
    }

    /// The probe regions that a single `column = value` constraint can match.
    fn value_candidates(&self, value: &Value) -> Option<HashSet<RegionId>> {
        let query = partition::expr::col(self.key.column.as_str()).eq(value.clone());
        // `always_supplied_column` stays `None`: a writer may omit the partition column, and the
        // resulting default value would route through the `NULL` hash route.
        match ConstraintPruner::prune_regions_with_scan_equalities(
            std::slice::from_ref(&query),
            &self.partitions,
            self.column_datatypes.clone(),
            std::slice::from_ref(&query),
            None,
        ) {
            Ok(regions) => Some(regions.into_iter().collect()),
            Err(err) => {
                debug!("Failed to prune the probe regions of the broadcast join: {err}");
                None
            }
        }
    }
}

/// A direct `[lower, upper)` rule, with either end optionally unbounded. Borrow the
/// route literals so lookup needs no allocation per key, including for string columns.
struct ProbeRange<'a> {
    lower: Option<&'a Value>,
    upper: Option<&'a Value>,
    id: RegionId,
}

impl<'a> ProbeRange<'a> {
    /// Only disjoint intervals admit a single match per key. Other shapes use the
    /// constraint pruner, including mixed dimensions and bounds needing coercion.
    fn index(partitions: &'a [PartitionInfo], key: &PruneKey) -> Option<(&'a Operand, Vec<Self>)> {
        let first = partitions.first()?.partition_expr.as_deref()?;
        let dimension = match first.lhs.as_ref() {
            Operand::Expr(left) => left.lhs.as_ref(),
            operand => operand,
        };
        let datatype = match dimension {
            Operand::Column(column) if column == &key.column => key.datatype.clone(),
            Operand::IcebergHash(hash) if hash.column() == key.column => IcebergHash::output_type(),
            _ => return None,
        };
        let mut ranges = Vec::with_capacity(partitions.len());
        for partition in partitions {
            let mut range = Self {
                lower: None,
                upper: None,
                id: partition.id,
            };
            let rule = partition.partition_expr.as_deref()?;
            match (rule.lhs.as_ref(), &rule.op, rule.rhs.as_ref()) {
                (Operand::Expr(left), RestrictedOp::And, Operand::Expr(right)) => {
                    range.add_bound(left, dimension, &datatype)?;
                    range.add_bound(right, dimension, &datatype)?;
                }
                _ => range.add_bound(rule, dimension, &datatype)?,
            }
            if let (Some(start), Some(end)) = (range.lower, range.upper)
                && start >= end
            {
                return None;
            }
            ranges.push(range);
        }
        ranges.sort_unstable_by_key(|range| range.lower);
        for pair in ranges.windows(2) {
            if pair[0].upper? > pair[1].lower? {
                return None;
            }
        }
        Some((dimension, ranges))
    }

    fn add_bound(
        &mut self,
        rule: &'a PartitionExpr,
        dimension: &Operand,
        datatype: &ConcreteDataType,
    ) -> Option<()> {
        let Operand::Value(value) = rule.rhs.as_ref() else {
            return None;
        };
        if rule.lhs.as_ref() != dimension || &value.data_type() != datatype {
            return None;
        }
        match rule.op {
            RestrictedOp::GtEq if self.lower.is_none() => self.lower = Some(value),
            RestrictedOp::Lt if self.upper.is_none() => self.upper = Some(value),
            _ => return None,
        }
        Some(())
    }
}

/// One equality of the remote join whose two sides are direct columns of the same type and whose
/// probe column is the partition column of the probe table.
#[derive(Debug)]
struct PruneKey {
    /// The position of the key in the schema of the data slot.
    slot_index: usize,
    /// The name of the key field in the build batches.
    field: String,
    /// The probe table column that the build key is compared against.
    column: String,
    /// The declared type of the key, as the partition rules of the probe table name it.
    datatype: ConcreteDataType,
}

impl PruneKey {
    fn vector(&self, batch: &RecordBatch) -> Option<datatypes::vectors::VectorRef> {
        let schema = batch.schema();
        let index = schema.index_of(&self.field).ok()?;
        // A key field at another position, or of another type, means that the plan and the data
        // do not belong together: the key then bounds nothing instead of reading another column.
        if index != self.slot_index
            || schema.field(index).data_type() != &self.datatype.as_arrow_type()
        {
            return None;
        }
        Helper::try_into_vector(batch.column(index)).ok()
    }

    /// The distinct build key values, or `None` when the build side does not bound them. An empty
    /// set means that no build row holds a non-NULL key.
    fn values(&self, batches: &[RecordBatch]) -> Option<Vec<Value>> {
        let mut listed = Vec::new();
        for batch in batches {
            let vector = self.vector(batch)?;
            for row in 0..vector.len() {
                if vector.is_null(row) {
                    continue;
                }
                let value = vector.get(row);
                // Both limits are checked per row: a single wide batch must not read every row, and
                // one oversized key costs more frontend work than the regions it saves.
                if let Value::String(text) = &value
                    && text.len() > MAX_KEY_BYTES
                {
                    return None;
                }
                if let Err(index) = listed.binary_search(&value) {
                    if listed.len() == MAX_EXACT_VALUES {
                        return None;
                    }
                    listed.insert(index, value);
                }
            }
        }
        Some(listed)
    }
}

/// Resolves one `on` pair of `join` into the key that restricts the probe regions.
fn resolve_key(
    join: &Join,
    build_key: &Expr,
    probe_key: &Expr,
    table: &TableInfo,
    partition_columns: &HashSet<String>,
) -> Option<PruneKey> {
    let (Expr::Column(build_column), Expr::Column(probe_column)) = (build_key, probe_key) else {
        return None;
    };
    let slot_index = join.left.schema().index_of_column(build_column).ok()?;
    let field = join.left.schema().field(slot_index);
    // One bare column per side of the same type: a coercion or a computation could make one side
    // agree with values that the other side never takes.
    let probe_index = join.right.schema().index_of_column(probe_column).ok()?;
    if field.data_type() != join.right.schema().field(probe_index).data_type() {
        return None;
    }
    let column = probe_scan_column(&join.right, probe_column, table)?;
    // The literal carries the declared type of the column, which its partition rules compare.
    let datatype = table
        .meta
        .schema
        .column_schema_by_name(&column)?
        .data_type
        .clone();
    if !partition_columns.contains(&column)
        || &datatype.as_arrow_type() != field.data_type()
        || !is_integer_or_string(&datatype)
    {
        return None;
    }
    Some(PruneKey {
        slot_index,
        field: field.name().clone(),
        column,
        datatype,
    })
}

/// The probe table column that `column` of `plan` reads, resolved to the scan of `table`.
///
/// Only nodes that hand a column through unchanged are followed: a filter and a projection of a
/// bare column.
fn probe_scan_column(plan: &LogicalPlan, column: &Column, table: &TableInfo) -> Option<String> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let is_probe_table = scan
                .source
                .downcast_ref::<DefaultTableSource>()
                .and_then(|source| {
                    source
                        .table_provider
                        .downcast_ref::<DfTableProviderAdapter>()
                })
                .is_some_and(|provider| {
                    provider.table().table_info().table_id() == table.table_id()
                });
            if !is_probe_table {
                return None;
            }
            let index = plan.schema().index_of_column(column).ok()?;
            Some(scan.projected_schema.field(index).name().clone())
        }
        LogicalPlan::Projection(projection) => {
            let index = projection.schema.index_of_column(column).ok()?;
            match projection.expr.get(index)? {
                Expr::Column(inner) => probe_scan_column(&projection.input, inner, table),
                Expr::Alias(alias) => match alias.expr.as_ref() {
                    Expr::Column(inner) => probe_scan_column(&projection.input, inner, table),
                    _ => None,
                },
                _ => None,
            }
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let index = plan.schema().index_of_column(column).ok()?;
            let (qualifier, field) = alias.input.schema().qualified_field(index);
            let source = Column::new(qualifier.cloned(), field.name());
            probe_scan_column(&alias.input, &source, table)
        }
        LogicalPlan::Filter(filter) => probe_scan_column(&filter.input, column, table),
        _ => None,
    }
}

fn is_integer_or_string(datatype: &ConcreteDataType) -> bool {
    matches!(
        datatype,
        ConcreteDataType::Int8(_)
            | ConcreteDataType::Int16(_)
            | ConcreteDataType::Int32(_)
            | ConcreteDataType::Int64(_)
            | ConcreteDataType::UInt8(_)
            | ConcreteDataType::UInt16(_)
            | ConcreteDataType::UInt32(_)
            | ConcreteDataType::UInt64(_)
            | ConcreteDataType::String(_)
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::DataType;
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use datafusion_common::{DFSchema, TableReference};
    use datafusion_expr::{LogicalPlanBuilder, col, lit};
    use datatypes::schema::{ColumnSchema, SchemaBuilder};
    use pretty_assertions::assert_eq;
    use table::TableRef;
    use table::metadata::TableId;
    use table::table::adapter::DfTableProviderAdapter;
    use table::test_util::EmptyTable;
    use table::test_util::table_info::test_table_info;

    use super::*;

    const PROBE_TABLE_ID: TableId = 1024;

    fn field(name: &str, datatype: DataType) -> arrow::datatypes::Field {
        arrow::datatypes::Field::new(name, datatype, true)
    }

    fn batch(
        fields: Vec<arrow::datatypes::Field>,
        columns: Vec<arrow::array::ArrayRef>,
    ) -> RecordBatch {
        RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns).unwrap()
    }

    fn number_batch(values: Vec<Option<u32>>) -> RecordBatch {
        batch(
            vec![field("number", DataType::UInt32)],
            vec![Arc::new(arrow::array::UInt32Array::from(values))],
        )
    }

    fn host_batch(values: Vec<Option<&str>>) -> RecordBatch {
        batch(
            vec![field("host", DataType::Utf8)],
            vec![Arc::new(arrow::array::StringArray::from(values))],
        )
    }

    /// A table named `probe` with the columns `number` and `host`.
    fn probe_table_info(table_id: TableId, partition_key_indices: Vec<usize>) -> TableInfo {
        let schema = Arc::new(
            SchemaBuilder::try_from_columns(vec![
                ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ])
            .unwrap()
            .build()
            .unwrap(),
        );
        let mut info = test_table_info(
            table_id,
            "probe",
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            schema,
        );
        info.meta.partition_key_indices = partition_key_indices;
        info
    }

    fn table_scan(table: TableRef, alias: &str) -> LogicalPlan {
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(table),
        )));
        LogicalPlanBuilder::scan(alias, source, None)
            .unwrap()
            .build()
            .unwrap()
    }

    /// The probe fragment of `table`: its scan under the alias `p`.
    fn probe_scan(table: &TableInfo) -> LogicalPlan {
        table_scan(EmptyTable::from_table_info(table), "p")
    }

    /// The data slot that the frontend binds the build side into, declaring `fields` as `build`.
    fn build_slot(fields: &[(&str, DataType)]) -> LogicalPlan {
        let schema = arrow::datatypes::Schema::new(
            fields
                .iter()
                .map(|(name, datatype)| field(name, datatype.clone()))
                .collect::<Vec<_>>(),
        );
        let dfschema = DFSchema::try_from_qualified_schema("build", &schema).unwrap();
        MaterializedInput::new(Arc::new(dfschema), Vec::new()).into_logical_plan()
    }

    fn join_of_type(
        build: LogicalPlan,
        probe: LogicalPlan,
        on: Vec<(Expr, Expr)>,
        join_type: JoinType,
        null_equality: NullEquality,
    ) -> LogicalPlan {
        LogicalPlan::Join(
            Join::try_new(
                Arc::new(build),
                Arc::new(probe),
                on,
                None,
                join_type,
                JoinConstraint::On,
                null_equality,
                false,
            )
            .unwrap(),
        )
    }

    /// The remote template of an `INNER` join on `on`, as the broadcast planner builds it.
    fn join(build: LogicalPlan, probe: LogicalPlan, on: Vec<(Expr, Expr)>) -> LogicalPlan {
        join_of_type(
            build,
            probe,
            on,
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        )
    }

    /// The remote template of a `build.number = p.number` join.
    fn number_join(build: LogicalPlan, probe: LogicalPlan) -> LogicalPlan {
        join(build, probe, vec![(col("build.number"), col("p.number"))])
    }

    fn partition(region_number: u32, expr: PartitionExpr) -> PartitionInfo {
        PartitionInfo {
            id: RegionId::new(PROBE_TABLE_ID, region_number),
            partition_expr: Some(Arc::new(expr)),
        }
    }

    /// `count` regions of `width`: region `n` holds `[(n - 1) * width, n * width)`.
    fn range_partitions(width: u32, count: u32) -> Vec<PartitionInfo> {
        let number = || partition::expr::col("number");
        (0..count)
            .map(|index| {
                partition(
                    index + 1,
                    number()
                        .gt_eq(Value::UInt32(index * width))
                        .and(number().lt(Value::UInt32((index + 1) * width))),
                )
            })
            .collect()
    }

    /// The expected pruned set.
    fn regions(region_numbers: &[u32]) -> HashSet<RegionId> {
        region_numbers
            .iter()
            .map(|number| RegionId::new(PROBE_TABLE_ID, *number))
            .collect()
    }

    fn pruner_of(
        remote: LogicalPlan,
        table: &TableInfo,
        partitions: &[PartitionInfo],
    ) -> BroadcastPruner {
        BroadcastPruner::try_new(&remote, table, partitions)
            .expect("the remote join is a prunable inner equi-join")
    }

    /// The build key only lets the stage read the regions that can hold one of its values.
    #[test]
    fn prunes_the_regions_of_the_build_keys() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![0]);
        let build = build_slot(&[("number", DataType::UInt32)]);
        let pruner = pruner_of(
            number_join(build, probe_scan(&table)),
            &table,
            &range_partitions(100, 3),
        );

        assert_eq!(
            pruner.prune(&[
                number_batch(vec![Some(50), None]),
                number_batch(vec![Some(50), Some(250)])
            ]),
            Some(regions(&[1, 3]))
        );
        // A `NULL` key matches nothing, so it only shrinks the set.
        assert_eq!(
            pruner.prune(&[number_batch(vec![None, Some(150)])]),
            Some(regions(&[2]))
        );
        // Without a non-NULL key the join has no row at all.
        assert_eq!(
            pruner.prune(&[number_batch(vec![None])]),
            Some(HashSet::new())
        );
        assert_eq!(pruner.prune(&[]), Some(HashSet::new()));
        // No rule matches 900, and its rows are in the region of the write fallback.
        assert_eq!(
            pruner.prune(&[number_batch(vec![Some(50), Some(900)])]),
            None
        );
    }

    /// A hash dimension is pruned by the hash of every build key, and the `NULL` route of a hash
    /// dimension stays a candidate because a writer may omit the partition column.
    #[test]
    fn prunes_hash_partitions_by_the_build_keys() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![1]);
        let hash = || Operand::IcebergHash(IcebergHash::new("host"));
        let partitions = vec![
            partition(1, hash().gt_eq(Value::Int32(0))),
            partition(2, hash().lt(Value::Int32(0))),
        ];
        let remote = join(
            build_slot(&[("host", DataType::Utf8)]),
            probe_scan(&table),
            vec![(col("build.host"), col("p.host"))],
        );
        let pruner = BroadcastPruner::try_new(&remote, &table, &partitions).unwrap();

        // The hash of "b" is negative, and a `NULL` route only satisfies the negative rule.
        assert_eq!(
            pruner.prune(&[host_batch(vec![Some("b")])]),
            Some(regions(&[2]))
        );
        // The hash of "a" is positive, which leaves the `NULL` route of region 2 a candidate.
        assert_eq!(
            pruner.prune(&[host_batch(vec![Some("a")])]),
            Some(regions(&[1, 2]))
        );
        let keys = (0..1000)
            .map(|i| format!("{i:0300}"))
            .filter(|s| IcebergHash::evaluate_str(s) < 0)
            .collect::<Vec<_>>();
        assert!(keys.len() > MAX_EXACT_VALUES);
        assert_eq!(
            pruner.prune(&[host_batch(keys.iter().map(|s| Some(s.as_str())).collect())]),
            Some(regions(&[2]))
        );
        assert_eq!(
            pruner.prune(&[host_batch(vec![None])]),
            Some(HashSet::new())
        );
    }

    #[test]
    fn hash_index_matches_constraint_pruning_for_integer_keys() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![0]);
        let hash = || Operand::IcebergHash(IcebergHash::new("number"));
        let partitions = [
            partition(0, hash().gt_eq(Value::Int32(1000000000))),
            partition(1, hash().lt(Value::Int32(0))),
            partition(
                2,
                hash()
                    .gt_eq(Value::Int32(0))
                    .and(hash().lt(Value::Int32(1000000000))),
            ),
        ];
        let remote = number_join(
            build_slot(&[("number", DataType::UInt32)]),
            probe_scan(&table),
        );
        let mut pruner = pruner_of(remote, &table, &partitions);
        for key in 0..100 {
            assert_eq!(
                pruner.prune(&[number_batch(vec![Some(key)])]),
                pruner.value_candidates(&Value::UInt32(key))
            );
        }
        pruner.partitions.remove(1);
        assert_eq!(pruner.prune(&[number_batch(vec![Some(1)])]), None);
        pruner.partitions.push(partition(
            1,
            partition::expr::col("number").lt(Value::UInt32(10)),
        ));
        assert!(ProbeRange::index(&pruner.partitions, &pruner.key).is_none());
    }

    #[test]
    fn looks_up_borrowed_strings_at_open_ended_boundaries() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![1]);
        let remote = join(
            build_slot(&[("host", DataType::Utf8)]),
            probe_scan(&table),
            vec![(col("build.host"), col("p.host"))],
        );
        let host = || partition::expr::col("host");
        let partitions = [
            partition(1, host().lt(Value::from("m"))),
            partition(2, host().gt_eq(Value::from("m"))),
        ];
        let pruner = pruner_of(remote, &table, &partitions);
        let long = "z".repeat(MAX_KEY_BYTES + 1);
        assert_eq!(
            pruner.prune(&[host_batch(vec![Some("m"), Some(&long), None])]),
            Some(regions(&[2]))
        );
        assert_eq!(
            pruner.prune(&[host_batch(vec![Some("")])]),
            Some(regions(&[1]))
        );
    }

    #[test]
    fn indexes_unordered_ranges_across_batches_without_listing_keys() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![0]);
        let build = build_slot(&[("number", DataType::UInt32)]);
        let mut partitions = range_partitions(10000, 4);
        partitions.reverse();
        let pruner = pruner_of(number_join(build, probe_scan(&table)), &table, &partitions);
        let many = number_batch((10000..20000).rev().map(Some).collect());
        assert_eq!(
            pruner.prune(&[many.clone(), number_batch(vec![None, Some(30000)])]),
            Some(regions(&[2, 4]))
        );
        assert_eq!(pruner.prune(&[many, number_batch(vec![Some(40000)])]), None);

        partitions.remove(1);
        let mut pruner = pruner;
        pruner.partitions = partitions;
        assert_eq!(pruner.prune(&[number_batch(vec![Some(20000)])]), None);
        pruner.partitions.push(partition(
            5,
            partition::expr::col("number").lt(Value::UInt32(15000)),
        ));
        assert!(ProbeRange::index(&pruner.partitions, &pruner.key).is_none());
        assert_eq!(
            pruner.prune(&[number_batch(
                (0..=MAX_EXACT_VALUES as u32).map(Some).collect()
            )]),
            None
        );
    }

    /// An outer or null-equal join keeps the rows that no build key matches.
    #[test]
    fn keeps_the_whole_route_for_a_join_it_cannot_reason_about() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![0]);
        let partitions = range_partitions(100, 3);
        let build = build_slot(&[("number", DataType::UInt32)]);
        for (join_type, null_equality) in [
            (JoinType::Left, NullEquality::NullEqualsNothing),
            (JoinType::Inner, NullEquality::NullEqualsNull),
        ] {
            let remote = join_of_type(
                build.clone(),
                probe_scan(&table),
                vec![(col("build.number"), col("p.number"))],
                join_type,
                null_equality,
            );
            assert!(BroadcastPruner::try_new(&remote, &table, &partitions).is_none());
        }
    }

    /// A key or a probe scan that does not name the partition column of the probe table places no
    /// constraint.
    #[test]
    fn keeps_the_whole_route_for_a_key_it_cannot_trace() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![0]);
        let partitions = range_partitions(100, 3);
        let build = build_slot(&[("number", DataType::UInt32)]);
        let increment = col("build.number") + lit(1u32);
        let cases = [
            // A key that is not a bare column.
            join(
                build.clone(),
                probe_scan(&table),
                vec![(increment, col("p.number"))],
            ),
            // A key whose two sides differ in type.
            number_join(
                build_slot(&[("number", DataType::UInt64)]),
                probe_scan(&table),
            ),
            // A key on a column that is not the partition dimension.
            join(
                build_slot(&[("host", DataType::Utf8)]),
                probe_scan(&table),
                vec![(col("build.host"), col("p.host"))],
            ),
            // A probe scan of another table.
            number_join(
                build.clone(),
                probe_scan(&probe_table_info(PROBE_TABLE_ID + 1, vec![0])),
            ),
            // A left input that is not the materialized data slot.
            number_join(
                probe_scan(&table),
                table_scan(EmptyTable::from_table_info(&table), "other"),
            ),
        ];
        for remote in cases {
            assert!(BroadcastPruner::try_new(&remote, &table, &partitions).is_none());
        }

        // A route that the table cannot describe decides nothing either.
        let remote = number_join(build, probe_scan(&table));
        let unknown = vec![partition(
            1,
            partition::expr::col("missing").gt_eq(Value::UInt32(0)),
        )];
        assert!(BroadcastPruner::try_new(&remote, &table, &unknown).is_none());
        let partial = vec![
            partition(1, partition::expr::col("number").lt(Value::UInt32(100))),
            PartitionInfo {
                id: RegionId::new(PROBE_TABLE_ID, 2),
                partition_expr: None,
            },
        ];
        assert!(BroadcastPruner::try_new(&remote, &table, &partial).is_none());
    }

    /// A build batch that does not carry the key field of the data slot is not the build side.
    #[test]
    fn keeps_the_whole_route_for_batches_of_another_shape() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![0]);
        let build = build_slot(&[("number", DataType::UInt32), ("host", DataType::Utf8)]);
        let pruner = pruner_of(
            number_join(build, probe_scan(&table)),
            &table,
            &range_partitions(100, 3),
        );

        // The same fields in another order.
        let swapped = batch(
            vec![
                field("host", DataType::Utf8),
                field("number", DataType::UInt32),
            ],
            vec![
                Arc::new(arrow::array::StringArray::from(vec![Some("a")])),
                Arc::new(arrow::array::UInt32Array::from(vec![Some(250)])),
            ],
        );
        assert_eq!(pruner.prune(&[swapped]), None);
    }

    /// A projection on the way to the scan reorders the probe key, and the pruner follows it back
    /// to the table column that it reads.
    #[test]
    fn resolves_a_probe_key_behind_a_projection() {
        let table = probe_table_info(PROBE_TABLE_ID, vec![0]);
        let projection = LogicalPlanBuilder::from(probe_scan(&table))
            .project(vec![
                Expr::Column(Column::new(Some(TableReference::from("p")), "host")),
                Expr::Column(Column::new(Some(TableReference::from("p")), "number")),
            ])
            .unwrap()
            .build()
            .unwrap();
        let pruner = pruner_of(
            number_join(build_slot(&[("number", DataType::UInt32)]), projection),
            &table,
            &range_partitions(100, 3),
        );

        assert_eq!(
            pruner.prune(&[number_batch(vec![Some(250)])]),
            Some(regions(&[3]))
        );
    }
}
