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

//! A series frame published under another value-field name.
//!
//! A frame names its value field by the column its producer read it from, so two metrics that
//! store their one value in differently named columns publish two layouts. A consumer that reads
//! them into one stream - a union over discovered metrics - needs one layout, and a Prometheus
//! sample carries no field name of its own: this node re-declares the name.
//!
//! A re-declaration moves nothing: the payload, the labels, the timestamp values, the ordering and
//! every nullability stay the input's, and a batch is published by re-binding the struct array over
//! the arrays it already holds, so no value is moved.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, StructArray};
use datafusion::arrow::datatypes::{DataType, Fields, Schema, SchemaBuilder, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DFSchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::DataFusionError;
use datafusion::execution::context::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datatypes::series::frame::SeriesFrameDeclaration;
use futures::StreamExt;

/// The frame column carrying the value fields.
const FIELDS_COLUMN: &str = "fields";

/// The logical node: one series frame declared with the value field `field`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FrameRedeclare {
    field: String,
    input: LogicalPlan,
    schema: DFSchemaRef,
}

impl FrameRedeclare {
    pub const fn name() -> &'static str {
        "FrameRedeclare"
    }

    /// `input` published with its value field renamed to `field`.
    ///
    /// The input must be a series frame carrying exactly one value field.
    pub fn try_new(input: LogicalPlan, field: String) -> datafusion::error::Result<Self> {
        let schema = redeclared_schema(input.schema().as_arrow(), &field)?;
        Ok(Self {
            field,
            input,
            schema: Arc::new(datafusion::common::DFSchema::try_from(schema)?),
        })
    }

    /// The value field this node publishes.
    pub fn field(&self) -> &str {
        &self.field
    }

    /// The physical node over `input`, which must publish this node's input schema.
    pub fn to_execution_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(FrameRedeclareExec::try_new(
            input,
            self.field.clone(),
        )?))
    }
}

impl UserDefinedLogicalNodeCore for FrameRedeclare {
    fn name(&self) -> &str {
        Self::name()
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "FrameRedeclare: fields=[{}]", self.field)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> datafusion::error::Result<Self> {
        if inputs.len() != 1 {
            return Err(DataFusionError::Internal(
                "FrameRedeclare should have exactly one input".to_string(),
            ));
        }
        Self::try_new(inputs.swap_remove(0), self.field.clone())
    }
}

impl PartialOrd for FrameRedeclare {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        // The schema follows from the field and the input, so it adds nothing to the order.
        (&self.field, &self.input).partial_cmp(&(&other.field, &other.input))
    }
}

/// The value-field members a frame schema declares.
fn value_members(schema: &Schema) -> datafusion::error::Result<Fields> {
    let (_, field) = schema.column_with_name(FIELDS_COLUMN).ok_or_else(|| {
        DataFusionError::Plan("a re-declared frame has no value fields column".to_string())
    })?;
    let DataType::Struct(members) = field.data_type() else {
        return Err(DataFusionError::Plan(
            "a re-declared frame's value fields are not a struct".to_string(),
        ));
    };
    Ok(members.clone())
}

/// `input` with its value field renamed to `field`, everything else as it was.
///
/// The declaration is the only thing that moves: the member keeps its payload type, its
/// nullability and its metadata, and every other column is copied verbatim, so the label mode,
/// the content, the grid and the ordering the frame states still describe it.
fn redeclared_schema(input: &Schema, field: &str) -> datafusion::error::Result<Schema> {
    SeriesFrameDeclaration::parse(input).map_err(|error| {
        DataFusionError::Plan(format!(
            "a re-declared frame must be a series frame: {error}"
        ))
    })?;
    let members = value_members(input)?;
    if members.len() != 1 {
        return Err(DataFusionError::Plan(format!(
            "a frame of {} value fields cannot be declared as one",
            members.len()
        )));
    }
    let member = members[0].as_ref().clone().with_name(field);
    let mut schema = SchemaBuilder::from(input);
    let (index, _) = input.column_with_name(FIELDS_COLUMN).ok_or_else(|| {
        DataFusionError::Plan("a re-declared frame has no value fields column".to_string())
    })?;
    let column = schema.field_mut(index);
    let updated = column
        .as_ref()
        .clone()
        .with_data_type(DataType::Struct(Fields::from(vec![member])));
    *column = Arc::new(updated);
    Ok(schema.finish())
}

/// The physical node: the input's frames republished under this node's value-field name.
#[derive(Debug)]
pub struct FrameRedeclareExec {
    input: Arc<dyn ExecutionPlan>,
    /// The layout the child must publish.
    input_schema: SchemaRef,
    /// The value field this node declares.
    field: String,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl FrameRedeclareExec {
    fn try_new(input: Arc<dyn ExecutionPlan>, field: String) -> datafusion::error::Result<Self> {
        let input_schema = input.schema();
        let schema = Arc::new(redeclared_schema(input_schema.as_ref(), &field)?);
        let partition_count = input.properties().partitioning.partition_count().max(1);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            datafusion::physical_plan::Partitioning::UnknownPartitioning(partition_count),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            input,
            input_schema,
            field,
            schema,
            properties,
        })
    }
}

/// `batch` republished under `members` and `schema`: its value fields re-bound over the arrays it
/// already holds.
fn redeclare_batch(
    batch: &RecordBatch,
    input_schema: &SchemaRef,
    members: &Fields,
    schema: &SchemaRef,
) -> datafusion::error::Result<RecordBatch> {
    if batch.schema() != *input_schema {
        return Err(DataFusionError::Execution(
            "a re-declared frame's child published another schema".to_string(),
        ));
    }
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    let (index, _) = input_schema
        .column_with_name(FIELDS_COLUMN)
        .ok_or_else(|| {
            DataFusionError::Execution("a re-declared frame has no value fields column".to_string())
        })?;
    let array = batch.column(index);
    let values = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(
                "a re-declared frame's value fields are not a struct".to_string(),
            )
        })?;
    columns[index] = Arc::new(StructArray::new(
        members.clone(),
        values.columns().to_vec(),
        values.nulls().cloned(),
    ));
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(DataFusionError::from)
}

impl DisplayAs for FrameRedeclareExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "FrameRedeclareExec: fields=[{}]", self.field)
    }
}

impl ExecutionPlan for FrameRedeclareExec {
    fn name(&self) -> &str {
        "FrameRedeclareExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>,
    ) -> datafusion::error::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "FrameRedeclare requires one child, got {}",
                children.len()
            )));
        }
        let mut children = children;
        Ok(Arc::new(Self::try_new(
            children.swap_remove(0),
            self.field.clone(),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let input_schema = Arc::clone(&self.input_schema);
        let members = value_members(self.schema.as_ref())?;
        let schema = Arc::clone(&self.schema);
        let batches = input.map(move |batch| match batch {
            Ok(batch) => redeclare_batch(&batch, &input_schema, &members, &schema),
            Err(error) => Err(error),
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_query::series_frame::series_frame_ordering;
    use datafusion::arrow::array::{Array, Float64Array, StructArray};
    use datafusion::arrow::buffer::{Buffer, ScalarBuffer};
    use datafusion::arrow::datatypes::SchemaRef;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::logical_expr::EmptyRelation;
    use datafusion::prelude::SessionContext;
    use datatypes::series::frame::{
        FrameLabelMode, pack_raw_series_chunk, unpack_raw_series_frame,
    };
    use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
    use datatypes::series::samples::{FieldSpec, SampleRef, Samples, SeriesFields, SeriesSchema};
    use datatypes::series::{Label, SeriesLabels, SeriesOrdering};
    use futures::TryStreamExt;
    use store_api::region_engine::RawLabelSource;

    use super::*;

    /// The series schema a source of the one value field `name` binds.
    fn source_schema(name: &str) -> Arc<SeriesSchema> {
        Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec {
                name: Arc::from(name),
            }]),
            eval_grid: None,
        })
    }

    /// The explicit-label raw frame of the one value field `name`.
    fn frame_schema(name: &str) -> SchemaRef {
        common_query::series_frame::raw_series_frame_schema_with_ordering(
            &source_schema(name),
            &RawLabelSource::Explicit,
            SeriesOrdering::Contiguous,
        )
        .expect("the fixture frame is legal")
    }

    /// The explicit-label raw frame of the two value fields `a` and `b`.
    fn two_field_frame() -> SchemaRef {
        let series = SeriesSchema {
            fields: Arc::from([
                FieldSpec {
                    name: Arc::from("a"),
                },
                FieldSpec {
                    name: Arc::from("b"),
                },
            ]),
            eval_grid: None,
        };
        common_query::series_frame::raw_series_frame_schema_with_ordering(
            &series,
            &RawLabelSource::Explicit,
            SeriesOrdering::Contiguous,
        )
        .expect("the fixture frame is legal")
    }

    /// One chunk of `{__name__="cpu", host="h"}` at `times` holding `values`.
    fn chunk(times: &[i64], values: &[f64]) -> RawSeriesChunk {
        RawSeriesChunk::try_new(
            &source_schema("humidity"),
            Buffer::from(Vec::<u8>::new()),
            Some(
                SeriesLabels::try_new(
                    Some(Arc::from("cpu")),
                    vec![Label {
                        name: Arc::from("host"),
                        value: Arc::from("h"),
                    }],
                )
                .expect("the fixture labels are legal"),
            ),
            RawTimestamps::try_new(ScalarBuffer::from(times.to_vec()))
                .expect("ascending timestamps"),
            SeriesFields::try_from_vec(vec![Samples::from_float(Float64Array::from(
                values.iter().map(|value| Some(*value)).collect::<Vec<_>>(),
            ))])
            .expect("one sample per timestamp"),
            true,
        )
        .expect("a legal raw chunk")
    }

    /// The one frame batch of that chunk, as a source that bound `humidity` publishes it.
    fn source_batch() -> RecordBatch {
        let packed = pack_raw_series_chunk(
            &source_schema("humidity"),
            FrameLabelMode::Explicit,
            None,
            &chunk(&[1000, 2000], &[60.0, 61.5]),
        )
        .expect("the fixture chunk packs");
        assert_eq!(1, packed.len(), "one chunk is one frame row");
        packed.into_iter().next().unwrap()
    }

    /// A leaf publishing `batch` under its own schema, in one partition.
    fn source_exec(batch: &RecordBatch) -> Arc<dyn ExecutionPlan> {
        Arc::new(DataSourceExec::new(Arc::new(
            MemorySourceConfig::try_new(&[vec![batch.clone()]], batch.schema(), None)
                .expect("the fixture batch matches its frame"),
        )))
    }

    /// Every batch `root` publishes on its one partition.
    async fn publish(root: &FrameRedeclareExec) -> Vec<RecordBatch> {
        let stream = root
            .execute(0, SessionContext::default().task_ctx())
            .expect("the fixture root has one partition");
        stream.try_collect().await.expect("the frames publish")
    }

    /// The value fields column of a frame batch.
    fn value_fields(batch: &RecordBatch) -> &StructArray {
        batch
            .column_by_name(FIELDS_COLUMN)
            .expect("a frame carries its value fields")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("the value fields are a struct")
    }

    /// The rename keeps every sample, every column and every declaration but the one name.
    #[tokio::test]
    async fn frame_redeclare_publishes_the_same_frame_under_another_name() {
        let source = source_batch();
        let exec = FrameRedeclareExec::try_new(source_exec(&source), "temperature".to_string())
            .expect("one field re-declares as one field");

        // The declared layout is the source frame with the one name replaced: same payload
        // types, same nullability, same ordering and the same reserved metadata.
        let declared = frame_schema("temperature");
        assert_eq!(&declared, &exec.schema());
        assert_eq!(
            Some(SeriesOrdering::Contiguous),
            series_frame_ordering(exec.schema().as_ref()).ok(),
            "the published frame keeps the ordering it was read under"
        );

        let published = publish(&exec).await;
        assert_eq!(1, published.len());
        assert_eq!(&declared, &published[0].schema(), "one batch, one layout");

        // Re-binding the struct reuses the arrays the source already held: no value is copied.
        let original = value_fields(&source);
        let renamed = value_fields(&published[0]);
        assert_eq!(source.num_rows(), renamed.len(), "every row is published");
        assert!(
            Arc::ptr_eq(renamed.column(0), original.column(0)),
            "the value arrays are the source's own"
        );
        for column in ["read_key", "is_last", "time", "name", "labels"] {
            let index = published[0].schema().index_of(column).unwrap();
            assert!(
                Arc::ptr_eq(published[0].column(index), source.column(index)),
                "the {column} column is carried over"
            );
        }

        // The published frame decodes under the new name to the same samples and timestamps.
        let decoded = unpack_raw_series_frame(
            &source_schema("temperature"),
            FrameLabelMode::Explicit,
            None,
            &published[0],
        )
        .expect("the renamed frame decodes");
        assert_eq!(1, decoded.len());
        assert_eq!(
            vec![1000, 2000],
            decoded[0]
                .time
                .as_buffer()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            "the samples keep their timestamps"
        );
        assert_eq!(1, decoded[0].fields.len());
        let values = &decoded[0].fields.as_slice()[0];
        assert_eq!(
            vec![Some(60.0), Some(61.5)],
            (0..values.len())
                .map(|index| match values.sample(index) {
                    SampleRef::Float(value) => Some(value),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            "the samples keep their values"
        );
        assert!(decoded[0].is_last, "the chain still closes where it did");
    }

    /// A frame of no single value field is refused before it can publish.
    #[test]
    fn frame_redeclare_refuses_a_frame_it_cannot_restate() {
        let two = two_field_frame();
        let error =
            redeclared_schema(&two, "a").expect_err("two value fields cannot be declared as one");
        assert!(
            error.to_string().contains("cannot be declared as one"),
            "{error}"
        );
        assert!(redeclared_schema(&frame_schema("humidity"), "a").is_ok());

        // The logical node refuses the same shapes, and a plan that is not a frame at all.
        let frame = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                datafusion::common::DFSchema::try_from(frame_schema("humidity")).unwrap(),
            ),
        });
        let redeclare = FrameRedeclare::try_new(frame, "a".to_string())
            .expect("one value field re-declares as one field");
        assert_eq!("a", redeclare.field());
        let not_a_frame = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(datafusion::common::DFSchema::empty()),
        });
        assert!(
            FrameRedeclare::try_new(not_a_frame, "a".to_string())
                .expect_err("an empty relation declares no frame")
                .to_string()
                .contains("must be a series frame")
        );
    }
}
