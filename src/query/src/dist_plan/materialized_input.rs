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

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchemaRef, Result};
use datafusion_expr::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// The data slot of a remote join: the receiving end of the local
/// [`Materialize`](crate::dist_plan::MaterializeLogicalPlan) stage.
///
/// It is a leaf of the remote plan, so it carries the schema of the build side and the
/// batches the frontend sends along with the plan. Before the frontend binds the data the
/// batch list is empty; the node is then a schema-only slot that must not be executed,
/// i.e. encoded as an empty table.
///
/// The payload is identified by its allocation, not by its content: two slots holding the
/// same rows are the same slot only when one is a clone of the other. Comparing the batches
/// themselves would cost a full payload walk per plan comparison, yet treating every slot of
/// a schema as one node lets equal-plan rewrites merge slots that read different rows
/// (`A = A` in the expression simplifier, the scalar subquery set of the physical planner).
#[derive(Debug, Clone)]
pub struct MaterializedInput {
    schema: DFSchemaRef,
    batches: Arc<Vec<RecordBatch>>,
    row_count: usize,
}

impl PartialEq for MaterializedInput {
    fn eq(&self, other: &Self) -> bool {
        self.schema == other.schema && Arc::ptr_eq(&self.batches, &other.batches)
    }
}
impl Eq for MaterializedInput {}
impl Hash for MaterializedInput {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.schema.hash(state);
        std::ptr::hash(Arc::as_ptr(&self.batches), state);
    }
}
impl PartialOrd for MaterializedInput {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self == other).then_some(Ordering::Equal)
    }
}

impl MaterializedInput {
    pub const NAME: &'static str = "greptime.materialized_input";

    pub fn new(schema: DFSchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self::with_batches(schema, Arc::new(batches))
    }

    /// Assigns the payload by reference, so every slot of a bound plan shares one identity.
    fn with_batches(schema: DFSchemaRef, batches: Arc<Vec<RecordBatch>>) -> Self {
        let row_count = batches.iter().map(RecordBatch::num_rows).sum();
        Self {
            schema,
            batches,
            row_count,
        }
    }

    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }
    pub fn arrow_schema(&self) -> arrow_schema::SchemaRef {
        Arc::new(self.schema.as_arrow().clone())
    }

    pub fn encode_batches(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        {
            let schema = self
                .batches
                .first()
                .map(|batch| batch.schema())
                .unwrap_or_else(|| self.arrow_schema());
            let mut writer = StreamWriter::try_new(&mut bytes, &schema)?;
            if self.batches.is_empty() {
                writer.write(&RecordBatch::new_empty(schema.clone()))?;
            } else {
                for batch in self.batches.iter() {
                    writer.write(batch)?;
                }
            }
            writer.finish()?;
        }
        Ok(bytes)
    }

    pub fn decode_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
        let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
        reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn into_logical_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// Binds `batches` into every data slot of `plan` without changing its shape.
    ///
    /// The remote join template is built by the analyzer with a schema-only slot; the
    /// physical layer fills it with the batches the local [`Materialize`](crate::dist_plan::MaterializeLogicalPlan)
    /// stage produced. Only the node payload changes, so no re-planning happens here.
    pub fn bind_batches(plan: LogicalPlan, batches: Vec<RecordBatch>) -> Result<LogicalPlan> {
        let batches = Arc::new(batches);
        let bound = plan.transform(move |node| {
            let LogicalPlan::Extension(extension) = &node else {
                return Ok(Transformed::no(node));
            };
            let Some(slot) = extension.node.as_any().downcast_ref::<MaterializedInput>() else {
                return Ok(Transformed::no(node));
            };
            let slot = MaterializedInput::with_batches(slot.schema.clone(), Arc::clone(&batches));
            Ok(Transformed::yes(slot.into_logical_plan()))
        })?;
        Ok(bound.data)
    }
}

impl UserDefinedLogicalNodeCore for MaterializedInput {
    fn name(&self) -> &str {
        Self::NAME
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }
    fn expressions(&self) -> Vec<datafusion_expr::Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "MaterializedInput rows={}", self.row_count)
    }
    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<datafusion_expr::Expr>,
        _inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        Ok(self.clone())
    }
}

/// The first data slot anywhere in `plan`.
#[cfg(test)]
pub(crate) fn find_slot(plan: &LogicalPlan) -> Option<&MaterializedInput> {
    use datafusion_common::tree_node::TreeNodeRecursion;

    let mut slots = Vec::new();
    let _ = plan.apply(|node| {
        if let LogicalPlan::Extension(extension) = node
            && let Some(slot) = extension.node.as_any().downcast_ref::<MaterializedInput>()
        {
            slots.push(slot);
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    slots.into_iter().next()
}

#[cfg(test)]
mod tests {
    use std::hash::DefaultHasher;

    use arrow::array::{BooleanArray, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use async_trait::async_trait;
    use datafusion::catalog::Session;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::functions_aggregate::expr_fn::max;
    use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_common::{DFSchema, DataFusionError};
    use datafusion_expr::expr::BinaryExpr;
    use datafusion_expr::simplify::SimplifyContext;
    use datafusion_expr::{Expr, JoinType, LogicalPlanBuilder, Operator, Subquery, col, lit};
    use datafusion_optimizer::simplify_expressions::{ExprSimplifier, SimplifyExpressions};

    use super::*;

    #[test]
    fn ipc_round_trip_preserves_schema_and_data() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ],
        )
        .unwrap();
        let df_schema = Arc::new(DFSchema::try_from(batch.schema().as_ref().clone()).unwrap());
        let node = MaterializedInput::new(df_schema, vec![batch.clone()]);
        let decoded = MaterializedInput::decode_batches(&node.encode_batches().unwrap()).unwrap();

        assert_eq!(decoded, vec![batch]);
        assert_eq!(decoded[0].schema(), node.arrow_schema());
    }

    #[test]
    fn bind_batches_fills_the_slot_without_changing_the_plan() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let df_schema = Arc::new(DFSchema::try_from(schema.as_ref().clone()).unwrap());
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))])
                .unwrap();
        let slot = MaterializedInput::new(df_schema.clone(), Vec::new());
        let probe = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("probe_id")])
            .unwrap()
            .build()
            .unwrap();
        let remote_input = LogicalPlanBuilder::from(slot.into_logical_plan())
            .join_on(probe, JoinType::Inner, vec![col("id").eq(col("probe_id"))])
            .unwrap()
            .build()
            .unwrap();

        let bound =
            MaterializedInput::bind_batches(remote_input.clone(), vec![batch.clone()]).unwrap();

        assert_eq!(
            remote_input.schema(),
            bound.schema(),
            "the shape is unchanged"
        );
        let bound_slot = find_slot(&bound).expect("the slot survives binding");
        assert_eq!(&[batch], bound_slot.batches());
        assert_eq!(df_schema, *bound_slot.schema());
        assert!(
            find_slot(&remote_input)
                .expect("the template starts with a slot")
                .batches()
                .is_empty()
        );
    }

    fn id_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn id_batch(schema: &Arc<Schema>, ids: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))]).unwrap()
    }

    fn df_schema_of(schema: &Arc<Schema>) -> DFSchemaRef {
        Arc::new(DFSchema::try_from(schema.as_ref().clone()).unwrap())
    }

    fn hash_of(node: &MaterializedInput) -> u64 {
        let mut hasher = DefaultHasher::new();
        node.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn cloned_slots_keep_their_identity_and_independent_slots_do_not() {
        let schema = id_schema();
        let df_schema = df_schema_of(&schema);
        let one_row = MaterializedInput::new(df_schema.clone(), vec![id_batch(&schema, vec![1])]);
        let other_rows = MaterializedInput::new(
            df_schema,
            vec![
                id_batch(&schema, (0..1024).collect()),
                id_batch(&schema, vec![7]),
            ],
        );

        let clone = one_row.clone();
        assert_eq!(one_row, clone, "a plan clone is the same slot");
        assert_eq!(hash_of(&one_row), hash_of(&clone));
        assert_eq!(Some(Ordering::Equal), one_row.partial_cmp(&clone));

        assert_ne!(one_row, other_rows, "the payload is part of the identity");
        assert_eq!(None, one_row.partial_cmp(&other_rows));
    }

    /// Feeds the byte length of everything hashed into its `finish`, so two equal values
    /// mean "the same amount of data was hashed".
    #[derive(Default)]
    struct ByteCountingHasher {
        bytes: u64,
    }

    impl Hasher for ByteCountingHasher {
        fn finish(&self) -> u64 {
            self.bytes
        }

        fn write(&mut self, bytes: &[u8]) {
            self.bytes += bytes.len() as u64;
        }
    }

    fn plan_hash_bytes(rows: i64) -> u64 {
        let schema = id_schema();
        let df_schema = df_schema_of(&schema);
        let slot = MaterializedInput::new(
            df_schema,
            vec![id_batch(&schema, (0..rows).collect::<Vec<_>>())],
        );
        let plan = LogicalPlanBuilder::from(slot.into_logical_plan())
            .project(vec![col("id")])
            .unwrap()
            .build()
            .unwrap();

        let mut hasher = ByteCountingHasher::default();
        plan.hash(&mut hasher);
        hasher.finish()
    }

    /// The optimizer hashes the whole plan once per pass
    /// (`LogicalPlanSignature::new(plan)`), so the cost must not follow the build side.
    #[test]
    fn plan_hash_does_not_grow_with_the_bound_payload() {
        assert_eq!(plan_hash_bytes(1), plan_hash_bytes(10_000));
    }

    /// `SELECT max(id)` over the payload of `slot`, as the subquery of a comparison.
    fn max_of_slot(slot: &MaterializedInput) -> Expr {
        let plan = LogicalPlanBuilder::from(slot.clone().into_logical_plan())
            .aggregate(Vec::<Expr>::new(), vec![max(col("id"))])
            .unwrap()
            .build()
            .unwrap();
        Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns: Default::default(),
            spans: Default::default(),
        })
    }

    fn comparison(left: &MaterializedInput, right: &MaterializedInput) -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(max_of_slot(left)),
            Operator::Eq,
            Box::new(max_of_slot(right)),
        ))
    }

    fn subquery_count(expr: &Expr) -> usize {
        let mut count = 0;
        expr.apply(|node| {
            if matches!(node, Expr::ScalarSubquery(_)) {
                count += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking an expression never fails");
        count
    }

    fn simplify(expr: Expr) -> Expr {
        ExprSimplifier::new(SimplifyContext::default())
            .simplify(expr)
            .unwrap()
    }

    /// `(SELECT max(id) FROM slot_a) = (SELECT max(id) FROM slot_b)`: the simplifier folds
    /// `A = A` into `A IS NOT NULL OR NULL`, which drops the right side of the comparison.
    #[test]
    fn the_cse_does_not_fold_a_comparison_of_two_slots() {
        let schema = id_schema();
        let df_schema = df_schema_of(&schema);
        let one = MaterializedInput::new(df_schema.clone(), vec![id_batch(&schema, vec![1])]);
        let two = MaterializedInput::new(df_schema, vec![id_batch(&schema, vec![2])]);

        assert_eq!(
            2,
            subquery_count(&simplify(comparison(&one, &two))),
            "the slots read different rows, so both subqueries must survive"
        );
        assert_eq!(
            1,
            subquery_count(&simplify(comparison(&one, &one.clone()))),
            "a cloned slot is the same slot, so `A = A` still folds"
        );
    }

    /// Plans a [`MaterializedInput`] as its own batches, as the distributed planner does.
    struct SlotPlanner;

    #[async_trait]
    impl ExtensionPlanner for SlotPlanner {
        async fn plan_extension(
            &self,
            _planner: &dyn PhysicalPlanner,
            node: &dyn datafusion_expr::UserDefinedLogicalNode,
            _logical_inputs: &[&LogicalPlan],
            _physical_inputs: &[Arc<dyn ExecutionPlan>],
            _session: &dyn Session,
            _planning_ctx: &PhysicalPlanningContext,
        ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
            let Some(slot) = node.as_any().downcast_ref::<MaterializedInput>() else {
                return Ok(None);
            };
            let schema = slot
                .batches()
                .first()
                .map(|batch| batch.schema())
                .unwrap_or_else(|| slot.arrow_schema());
            let source = MemorySourceConfig::try_new(&[slot.batches().to_vec()], schema, None)?;
            Ok(Some(Arc::new(DataSourceExec::new(Arc::new(source)))))
        }
    }

    /// Runs the projection `(SELECT max(id) FROM left) = (SELECT max(id) FROM right)` and
    /// returns its only value.
    async fn compared_value(left: &MaterializedInput, right: &MaterializedInput) -> Result<bool> {
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![comparison(left, right).alias("same")])
            .unwrap()
            .build()
            .unwrap();
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rules(vec![Arc::new(SimplifyExpressions::new())])
            .build();
        let optimized = state.optimize(&plan)?;
        let physical = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(SlotPlanner)])
            .create_physical_plan(&optimized, &state)
            .await?;
        let batches = collect(physical, state.task_ctx()).await?;
        let batch = batches.first().ok_or_else(|| {
            DataFusionError::Internal(
                "the placeholder row of the projection is missing".to_string(),
            )
        })?;
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| DataFusionError::Internal("the comparison is a boolean".to_string()))?;
        Ok(column.value(0))
    }

    /// The same comparison, executed: the physical planner collects the scalar subqueries of a
    /// plan into an `IndexSet`, so slots of one schema would share one subquery and one value.
    #[tokio::test]
    async fn a_comparison_of_two_slots_executes_both_subqueries() {
        let schema = id_schema();
        let df_schema = df_schema_of(&schema);
        let one = MaterializedInput::new(df_schema.clone(), vec![id_batch(&schema, vec![1])]);
        let two = MaterializedInput::new(df_schema, vec![id_batch(&schema, vec![2])]);

        assert!(
            !compared_value(&one, &two).await.unwrap(),
            "1 = 2, so the slots must not share one subquery"
        );
        assert!(
            compared_value(&one, &one.clone()).await.unwrap(),
            "a cloned slot reads the same rows"
        );
    }
}
