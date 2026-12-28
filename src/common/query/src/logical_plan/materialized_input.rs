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

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchemaRef, Result};
use datafusion_expr::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use datatypes::arrow::array::RecordBatch;
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::ipc::reader::StreamReader;
use datatypes::arrow::ipc::writer::StreamWriter;

/// The data slot of a remote join: the receiving end of the local
/// `MaterializeExec` stage.
///
/// It is a leaf of the remote plan, so it carries the schema of the build side and the
/// batches the frontend sends along with the plan. Before the frontend binds the data the
/// batch list is empty; the node is then a schema-only slot that must not be executed,
/// i.e. encoded as an empty table.
///
/// The payload is identified by its allocation, not by its content: two slots are the same slot
/// when one is a clone of the other, so independent slots holding the same rows stay distinct.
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

/// The part of the payload equal slots share: the dimensions of one batch.
fn batch_dimensions(batch: &RecordBatch) -> (usize, usize) {
    (batch.num_rows(), batch.num_columns())
}

impl Hash for MaterializedInput {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.schema.hash(state);
        self.batches.len().hash(state);
        for batch in self.batches.iter() {
            batch_dimensions(batch).hash(state);
        }
    }
}

impl PartialOrd for MaterializedInput {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if self.schema != other.schema {
            return None;
        }
        for (left, right) in self.batches.iter().zip(other.batches.iter()) {
            match batch_dimensions(left).cmp(&batch_dimensions(right)) {
                Ordering::Equal => {}
                ordering => return Some(ordering),
            }
        }
        match self.batches.len().cmp(&other.batches.len()) {
            // Equal dimensions do not make the same slot: the payload is an allocation.
            Ordering::Equal => (self == other).then_some(Ordering::Equal),
            ordering => Some(ordering),
        }
    }
}

impl MaterializedInput {
    /// Extension name used in Substrait plans.
    pub const NAME: &'static str = "greptime.materialized_input";

    /// Creates a data slot with the given schema and batches.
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

    /// Returns the batches bound to this slot.
    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    /// Returns the Arrow schema of this slot.
    pub fn arrow_schema(&self) -> SchemaRef {
        Arc::new(self.schema.as_arrow().clone())
    }

    /// Encodes the batches as an Arrow IPC stream, preserving the schema for empty inputs.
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

    /// Reads the batches from an Arrow IPC stream.
    pub fn decode_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
        let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
        reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Wraps the slot in a [`LogicalPlan::Extension`].
    pub fn into_logical_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// Binds `batches` into every data slot of `plan` without changing its shape.
    ///
    /// The remote join template is built by the analyzer with a schema-only slot; the
    /// physical layer fills it with the batches the local
    /// `MaterializeExec` stage produced. Only the node
    /// payload changes, so no re-planning happens here.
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

    /// The first data slot anywhere in `plan`.
    #[cfg(any(test, feature = "testing"))]
    pub fn find_slot(plan: &LogicalPlan) -> Option<&MaterializedInput> {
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

#[cfg(test)]
mod tests {
    use std::hash::DefaultHasher;

    use datafusion::functions_aggregate::expr_fn::max;
    use datafusion::optimizer::simplify_expressions::ExprSimplifier;
    use datafusion_common::DFSchema;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::expr::BinaryExpr;
    use datafusion_expr::simplify::SimplifyContext;
    use datafusion_expr::{Expr, JoinType, LogicalPlanBuilder, Operator, Subquery, col, lit};
    use datatypes::arrow::array::{Int64Array, StringArray};
    use datatypes::arrow::datatypes::{DataType, Field, Schema};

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
        let bound_slot = MaterializedInput::find_slot(&bound).expect("the slot survives binding");
        assert_eq!(&[batch], bound_slot.batches());
        assert_eq!(df_schema, *bound_slot.schema());
        assert!(
            MaterializedInput::find_slot(&remote_input)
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
        let same_rows = MaterializedInput::new(df_schema.clone(), vec![id_batch(&schema, vec![1])]);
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

        assert_ne!(
            one_row, same_rows,
            "a second allocation of the same rows is another slot"
        );
        assert_eq!(
            hash_of(&one_row),
            hash_of(&same_rows),
            "the hash only covers what equal slots share"
        );
        assert_eq!(
            None,
            one_row.partial_cmp(&same_rows),
            "slots of one shape that are not the same slot are unordered"
        );

        assert_ne!(one_row, other_rows, "the payload is part of the identity");
        assert!(
            one_row.partial_cmp(&other_rows).is_some(),
            "payloads of different shapes stay comparable"
        );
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
        let two = MaterializedInput::new(df_schema, vec![id_batch(&schema, vec![1])]);

        assert_eq!(
            2,
            subquery_count(&simplify(comparison(&one, &two))),
            "independent slots holding the same rows are still two slots"
        );
        assert_eq!(
            1,
            subquery_count(&simplify(comparison(&one, &one.clone()))),
            "a cloned slot is the same slot, so `A = A` still folds"
        );
    }
}
