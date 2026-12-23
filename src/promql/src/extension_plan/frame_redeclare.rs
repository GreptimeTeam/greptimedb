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

//! A series frame published under another value-field name and on another tick unit.
//!
//! A frame names its value field by the column its producer read it from, so two metrics that
//! store their one value in differently named columns publish two layouts. A consumer that reads
//! them into one stream - a union over discovered metrics - needs one layout, and a Prometheus
//! sample carries no field name of its own: this node re-declares the name.
//!
//! That union also reads one timeline. A table stores its time index in its own unit, so a source
//! whose unit is coarser than the union's publishes its ticks multiplied into the union's unit.
//! Widening is exact - a coarser tick is a whole number of the finer one - and a tick whose product
//! does not fit is refused rather than wrapped.
//!
//! A re-declaration moves nothing: the payload, the labels, the timestamp values, the ordering and
//! every nullability stay the input's, and a batch is published by re-binding the struct array over
//! the arrays it already holds, so no value is moved. Only a widened frame carries a new timestamp
//! array; its ticks are the ones its own batches show, multiplied into its unit.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int64Array, ListArray, StructArray};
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

use crate::raw_time::RawTimeUnit;

/// The frame column carrying the value fields.
const FIELDS_COLUMN: &str = "fields";

/// The frame column carrying the sample timestamps.
const TIME_COLUMN: &str = "time";

/// The logical node: one series frame whose one value field is renamed to `field` when set, and,
/// when `time_unit` is set, whose ticks are widened from that unit's first member into its second.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FrameRedeclare {
    field: Option<String>,
    time_unit: Option<(RawTimeUnit, RawTimeUnit)>,
    input: LogicalPlan,
    schema: DFSchemaRef,
}

impl FrameRedeclare {
    pub const fn name() -> &'static str {
        "FrameRedeclare"
    }

    /// `input` published with its value field renamed to `field`, when set, and when `time_unit`
    /// is set, its ticks widened from `time_unit.0` into `time_unit.1`, which is `time_unit.0` or
    /// finer.
    ///
    /// The input must be a series frame; renaming it to one field requires exactly one value field,
    /// while widening alone keeps the frame's declared fields as they are.
    pub fn try_new(
        input: LogicalPlan,
        field: Option<String>,
        time_unit: Option<(RawTimeUnit, RawTimeUnit)>,
    ) -> datafusion::error::Result<Self> {
        let time_unit = checked_time_unit(time_unit)?;
        let schema = redeclared_schema(input.schema().as_arrow(), field.as_deref())?;
        Ok(Self {
            field,
            time_unit,
            input,
            schema: Arc::new(datafusion::common::DFSchema::try_from(schema)?),
        })
    }

    /// The value field this node renames to, when it renames one; `None` keeps the input's
    /// declared fields.
    pub fn field(&self) -> Option<&str> {
        self.field.as_deref()
    }

    /// The unit this node publishes its frames' ticks in, given the unit its input hands them over
    /// in.
    pub fn published_time_unit(&self, input: RawTimeUnit) -> RawTimeUnit {
        self.time_unit.map_or(input, |(_, to)| to)
    }

    /// The physical node over `input`, which must publish this node's input schema.
    pub fn to_execution_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(FrameRedeclareExec::try_new(
            input,
            self.field.clone(),
            self.time_unit,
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
        let fields = self.field.clone().map_or_else(
            || declared_fields(self.schema.as_arrow()).join(", "),
            |field| field,
        );
        write!(f, "FrameRedeclare: fields=[{fields}]")?;
        if let Some((from, to)) = self.time_unit {
            write!(f, " time_unit={}->{}", from.as_str(), to.as_str())?;
        }
        Ok(())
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
        Self::try_new(inputs.swap_remove(0), self.field.clone(), self.time_unit)
    }
}

impl PartialOrd for FrameRedeclare {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        // The schema follows from the field, the unit and the input, so it adds nothing to the
        // order.
        (&self.field, self.time_unit, &self.input).partial_cmp(&(
            &other.field,
            other.time_unit,
            &other.input,
        ))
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

/// The value fields a frame schema declares, as their names in frame order.
fn declared_fields(schema: &Schema) -> Vec<String> {
    value_members(schema)
        .map(|members| {
            members
                .iter()
                .map(|member| member.name().to_string())
                .collect()
        })
        .unwrap_or_default()
}

/// `input` with its value field renamed to `field` when set, or unchanged when `field` is `None`.
///
/// The declaration is the only thing that moves: a renamed member keeps its payload type, its
/// nullability and its metadata, and every other column is copied verbatim, so the label mode,
/// the content, the grid and the ordering the frame states still describe it. Widening alone
/// keeps the frame's declared value fields, however many it has.
fn redeclared_schema(input: &Schema, field: Option<&str>) -> datafusion::error::Result<Schema> {
    SeriesFrameDeclaration::parse(input).map_err(|error| {
        DataFusionError::Plan(format!(
            "a re-declared frame must be a series frame: {error}"
        ))
    })?;
    let Some(field) = field else {
        return Ok(input.clone());
    };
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

/// The physical node: the input's frames republished under this node's value-field name when it
/// renames one, their ticks widened into this node's unit when it declares one.
#[derive(Debug)]
pub struct FrameRedeclareExec {
    input: Arc<dyn ExecutionPlan>,
    /// The layout the child must publish.
    input_schema: SchemaRef,
    /// The value field this node renames to, when it renames one.
    field: Option<String>,
    /// The unit the child's ticks are read in and the unit they are published in.
    time_unit: Option<(RawTimeUnit, RawTimeUnit)>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl FrameRedeclareExec {
    fn try_new(
        input: Arc<dyn ExecutionPlan>,
        field: Option<String>,
        time_unit: Option<(RawTimeUnit, RawTimeUnit)>,
    ) -> datafusion::error::Result<Self> {
        let time_unit = checked_time_unit(time_unit)?;
        let input_schema = input.schema();
        let schema = Arc::new(redeclared_schema(input_schema.as_ref(), field.as_deref())?);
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
            time_unit,
            schema,
            properties,
        })
    }
}

/// `time_unit` with its units checked and a unit published as it is read dropped: a frame that
/// declares the unit it already carries keeps its own timestamps.
fn checked_time_unit(
    time_unit: Option<(RawTimeUnit, RawTimeUnit)>,
) -> datafusion::error::Result<Option<(RawTimeUnit, RawTimeUnit)>> {
    let Some((from, to)) = time_unit else {
        return Ok(None);
    };
    from.widen_factor(to)?;
    Ok((from != to).then_some((from, to)))
}

/// `time` with the ticks it shows widened from `from` into `to`, for a batch of `rows` rows.
///
/// Only the ticks this batch shows are converted: a list's offsets address the array under them,
/// and a batch may be a window of one, so the copy is rebased onto that window and the values it
/// does not show are neither read nor judged.
fn widened_time(
    time: &ArrayRef,
    rows: usize,
    (from, to): (RawTimeUnit, RawTimeUnit),
) -> datafusion::error::Result<ArrayRef> {
    let malformed =
        |reason: &str| DataFusionError::Execution(format!("a widened frame's {reason}"));
    let times = time
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| malformed("time column is not a struct"))?;
    let [timestamps] = times.columns() else {
        return Err(malformed(
            "time column does not carry one timestamps member",
        ));
    };
    let timestamps = timestamps.slice(times.offset(), rows);
    let timestamps = timestamps
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| malformed("timestamps are not a list"))?;
    let ticks = timestamps
        .values()
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| malformed("timestamps are not 64-bit"))?;
    // `OffsetBuffer` keeps `rows + 1` nonnegative monotonic offsets for the sliced list.
    let offsets = timestamps.value_offsets();
    let first = offsets[0] as usize;
    let last = offsets[rows] as usize;
    if first > last || last > ticks.len() {
        return Err(malformed("timestamps address ticks they do not carry"));
    }
    let factor = from.widen_factor(to)?;
    let values: Int64Array = ticks.slice(first, last - first).try_unary(|tick| {
        tick.checked_mul(factor).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "sample timestamp {tick} ({}) overflows when it is widened to {}",
                from.as_str(),
                to.as_str()
            ))
        })
    })?;
    let DataType::List(member) = timestamps.data_type() else {
        return Err(malformed("timestamps are not a list"));
    };
    // The rows keep the windows they had, counted from the first tick this batch shows.
    let widened = ListArray::new(
        Arc::clone(member),
        timestamps.offsets().clone().subtract(offsets[0]),
        Arc::new(values),
        timestamps.nulls().cloned(),
    );
    Ok(Arc::new(StructArray::new(
        times.fields().clone(),
        vec![Arc::new(widened) as ArrayRef],
        times.nulls().cloned(),
    )))
}

/// `batch` republished under `members` and `schema`: its value fields re-bound over the arrays it
/// already holds and, from `time_unit`, its ticks widened, so the batch is assembled once.
fn redeclare_batch(
    batch: &RecordBatch,
    input_schema: &SchemaRef,
    members: &Fields,
    time_unit: Option<(RawTimeUnit, RawTimeUnit)>,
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
    if members != values.fields() {
        columns[index] = Arc::new(StructArray::new(
            members.clone(),
            values.columns().to_vec(),
            values.nulls().cloned(),
        ));
    }
    if let Some(time_unit) = time_unit {
        let (index, _) = input_schema.column_with_name(TIME_COLUMN).ok_or_else(|| {
            DataFusionError::Execution("a widened frame has no time column".to_string())
        })?;
        columns[index] = widened_time(batch.column(index), batch.num_rows(), time_unit)?;
    }
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(DataFusionError::from)
}

impl DisplayAs for FrameRedeclareExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let fields = self.field.clone().map_or_else(
            || declared_fields(self.schema.as_ref()).join(", "),
            |field| field,
        );
        write!(f, "FrameRedeclareExec: fields=[{fields}]")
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
            self.time_unit,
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
        let time_unit = self.time_unit;
        let schema = Arc::clone(&self.schema);
        let batches = input.map(move |batch| match batch {
            Ok(batch) => redeclare_batch(&batch, &input_schema, &members, time_unit, &schema),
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

    /// The series schema of the two value fields `a` and `b`.
    fn two_field_schema() -> Arc<SeriesSchema> {
        Arc::new(SeriesSchema {
            fields: Arc::from([
                FieldSpec {
                    name: Arc::from("a"),
                },
                FieldSpec {
                    name: Arc::from("b"),
                },
            ]),
            eval_grid: None,
        })
    }

    /// The explicit-label raw frame of the two value fields `a` and `b`.
    fn two_field_frame() -> SchemaRef {
        common_query::series_frame::raw_series_frame_schema_with_ordering(
            &two_field_schema(),
            &RawLabelSource::Explicit,
            SeriesOrdering::Contiguous,
        )
        .expect("the fixture frames are legal")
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

    /// The one frame row of a two-field chunk at `times` holding `values` in each field, as a
    /// source that binds `a` and `b` publishes it.
    fn two_field_source_batch() -> RecordBatch {
        let schema = two_field_schema();
        let packed = pack_raw_series_chunk(
            &schema,
            FrameLabelMode::Explicit,
            None,
            &RawSeriesChunk::try_new(
                &schema,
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
                RawTimestamps::try_new(ScalarBuffer::from(vec![1000i64, 2000]))
                    .expect("ascending timestamps"),
                SeriesFields::try_from_vec(vec![
                    Samples::from_float(Float64Array::from(vec![Some(60.0), Some(61.5)])),
                    Samples::from_float(Float64Array::from(vec![Some(70.0), Some(71.5)])),
                ])
                .expect("two samples per field"),
                true,
            )
            .expect("a legal two-field raw chunk"),
        )
        .expect("the fixture two-field chunk packs");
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

    /// Every tick the time column of `batch` shows, row after row.
    fn frame_ticks(batch: &RecordBatch) -> Vec<i64> {
        let times = batch
            .column_by_name(TIME_COLUMN)
            .expect("a frame carries its timestamps")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("the time column is a struct");
        let [timestamps] = times.columns() else {
            panic!("the time column carries one timestamps member");
        };
        let timestamps = timestamps.slice(times.offset(), batch.num_rows());
        let list = timestamps
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("the timestamps are a list");
        let ticks = list
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("the ticks are 64-bit");
        let offsets = list.value_offsets();
        (0..list.len())
            .flat_map(|row| {
                let start = usize::try_from(offsets[row]).expect("a tick window starts");
                let end = usize::try_from(offsets[row + 1]).expect("a tick window ends");
                (start..end)
                    .map(|index| ticks.value(index))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// The two frame rows of the fixtures, whose first row's tick overflows a widening.
    fn overflowing_pair() -> RecordBatch {
        let schema = frame_schema("humidity");
        let rows = [chunk(&[i64::MAX], &[1.0]), chunk(&[2_000], &[2.0])]
            .iter()
            .flat_map(|chunk| {
                pack_raw_series_chunk(
                    &source_schema("humidity"),
                    FrameLabelMode::Explicit,
                    None,
                    chunk,
                )
                .expect("the fixture chunks pack")
            })
            .collect::<Vec<_>>();
        datafusion::arrow::compute::concat_batches(&schema, &rows).expect("two rows concatenate")
    }

    /// The rename keeps every sample, every column and every declaration but the one name.
    #[tokio::test]
    async fn frame_redeclare_publishes_the_same_frame_under_another_name() {
        let source = source_batch();
        let exec = FrameRedeclareExec::try_new(
            source_exec(&source),
            Some("temperature".to_string()),
            None,
        )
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

    /// A frame published in another unit keeps every column and every declaration and multiplies
    /// its ticks into that unit.
    #[tokio::test]
    async fn frame_redeclare_widens_the_ticks_into_the_published_unit() {
        let source = source_batch();
        let exec = FrameRedeclareExec::try_new(
            source_exec(&source),
            None,
            Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        )
        .expect("a millisecond frame widens into microseconds");

        // The frame declares one name for its value field, and a unit is not part of that
        // declaration.
        let declared = frame_schema("humidity");
        assert_eq!(&declared, &exec.schema());
        let published = publish(&exec).await;
        assert_eq!(1, published.len());
        assert_eq!(&declared, &published[0].schema(), "one batch, one layout");
        assert_eq!(
            Some(SeriesOrdering::Contiguous),
            series_frame_ordering(published[0].schema().as_ref()).ok(),
            "the published frame keeps the ordering it was read under"
        );
        for column in ["read_key", "is_last", "name", "labels"] {
            let index = published[0].schema().index_of(column).unwrap();
            assert!(
                Arc::ptr_eq(published[0].column(index), source.column(index)),
                "the {column} column is carried over"
            );
        }
        assert!(
            Arc::ptr_eq(
                value_fields(&published[0]).column(0),
                value_fields(&source).column(0)
            ),
            "the values are the source's own"
        );
        assert!(
            Arc::ptr_eq(
                published[0].column_by_name(FIELDS_COLUMN).unwrap(),
                source.column_by_name(FIELDS_COLUMN).unwrap()
            ),
            "a same-name frame reuses its value fields column"
        );
        assert_eq!(vec![1_000_000, 2_000_000], frame_ticks(&published[0]));

        // The same unit is no conversion at all: the source's own time array is published.
        let unchanged = FrameRedeclareExec::try_new(
            source_exec(&source),
            None,
            Some((RawTimeUnit::Microsecond, RawTimeUnit::Microsecond)),
        )
        .expect("a frame declares the unit it already carries");
        let published = publish(&unchanged).await;
        assert!(
            Arc::ptr_eq(
                published[0].column_by_name(TIME_COLUMN).unwrap(),
                source.column_by_name(TIME_COLUMN).unwrap()
            ),
            "a frame of the same unit keeps its own timestamps"
        );
    }

    /// A batch that shows a window of a frame widens the ticks it shows and nothing else, so a
    /// value it only points at is neither read nor judged.
    #[tokio::test]
    async fn frame_redeclare_widens_only_the_ticks_a_batch_shows() {
        let batch = overflowing_pair();
        assert_eq!(2, batch.num_rows());

        // The first row's tick overflows the widening; the batch below shows only the second.
        let visible = batch.slice(1, 1);
        let exec = FrameRedeclareExec::try_new(
            source_exec(&visible),
            None,
            Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        )
        .expect("a frame declares the unit of its ticks");
        let published = publish(&exec).await;
        assert_eq!(1, published[0].num_rows());
        assert_eq!(vec![2_000_000], frame_ticks(&published[0]));

        // The whole frame widens row for row, and a tick whose product does not fit is refused
        // rather than wrapped.
        let exec = FrameRedeclareExec::try_new(
            source_exec(&batch),
            None,
            Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        )
        .expect("a frame declares the unit of its ticks");
        let stream = exec
            .execute(0, SessionContext::default().task_ctx())
            .expect("the fixture root has one partition");
        let error = stream
            .try_collect::<Vec<_>>()
            .await
            .expect_err("the widened tick does not fit");
        assert!(error.to_string().contains("overflows"), "{error}");
        assert!(error.to_string().contains(&i64::MAX.to_string()), "{error}");

        let negative = pack_raw_series_chunk(
            &source_schema("humidity"),
            FrameLabelMode::Explicit,
            None,
            &chunk(&[i64::MIN], &[1.0]),
        )
        .expect("the fixture chunk packs")
        .into_iter()
        .next()
        .expect("one chunk is one frame row");
        let exec = FrameRedeclareExec::try_new(
            source_exec(&negative),
            None,
            Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        )
        .expect("a frame declares the unit of its ticks");
        let stream = exec
            .execute(0, SessionContext::default().task_ctx())
            .expect("the fixture root has one partition");
        let error = stream
            .try_collect::<Vec<_>>()
            .await
            .expect_err("the widened negative tick does not fit");
        assert!(error.to_string().contains("overflows"), "{error}");
        assert!(error.to_string().contains(&i64::MIN.to_string()), "{error}");
    }

    #[tokio::test]
    async fn frame_redeclare_widens_ticks_before_the_epoch() {
        let source = pack_raw_series_chunk(
            &source_schema("humidity"),
            FrameLabelMode::Explicit,
            None,
            &chunk(&[-1_000, 0, 1_000], &[1.0, 2.0, 3.0]),
        )
        .expect("the fixture chunk packs")
        .into_iter()
        .next()
        .expect("one chunk is one frame row");
        let exec = FrameRedeclareExec::try_new(
            source_exec(&source),
            None,
            Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        )
        .expect("a millisecond frame widens into microseconds");
        let published = publish(&exec).await;
        assert_eq!(vec![-1_000_000, 0, 1_000_000], frame_ticks(&published[0]));
    }

    /// A frame of no single value field cannot be renamed before it publishes; widening it
    /// without renaming keeps the fields it declares.
    #[test]
    fn frame_redeclare_refuses_a_frame_it_cannot_restate() {
        let two = two_field_frame();
        let error = redeclared_schema(&two, Some("a"))
            .expect_err("two value fields cannot be declared as one");
        assert!(
            error.to_string().contains("cannot be declared as one"),
            "{error}"
        );
        assert!(redeclared_schema(&frame_schema("humidity"), Some("a")).is_ok());
        assert!(redeclared_schema(&two, None).is_ok());

        // The logical node refuses the same shapes, and a plan that is not a frame at all.
        let frame = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                datafusion::common::DFSchema::try_from(frame_schema("humidity")).unwrap(),
            ),
        });
        let redeclare = FrameRedeclare::try_new(frame, Some("a".to_string()), None)
            .expect("one value field re-declares as one field");
        assert_eq!(Some("a"), redeclare.field());
        let two_frame = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(datafusion::common::DFSchema::try_from(two_field_frame()).unwrap()),
        });
        assert!(
            FrameRedeclare::try_new(
                two_frame.clone(),
                Some("a".to_string()),
                Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
            )
            .is_err(),
            "a multi-field frame cannot rename a field"
        );
        assert!(
            FrameRedeclare::try_new(
                two_frame,
                None,
                Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
            )
            .is_ok(),
            "a multi-field frame widens without renaming"
        );
        let not_a_frame = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(datafusion::common::DFSchema::empty()),
        });
        assert!(
            FrameRedeclare::try_new(not_a_frame, Some("a".to_string()), None)
                .expect_err("an empty relation declares no frame")
                .to_string()
                .contains("must be a series frame")
        );
    }

    /// A frame that keeps its multi-field declaration can still widen its ticks.
    #[tokio::test]
    async fn frame_redeclare_widens_a_multi_field_frame_without_renaming_it() {
        let source = two_field_source_batch();
        let exec = FrameRedeclareExec::try_new(
            source_exec(&source),
            None,
            Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        )
        .expect("a multi-field frame widens without renaming");
        let declared = two_field_frame();
        assert_eq!(&declared, &exec.schema());

        let published = publish(&exec).await;
        assert_eq!(1, published.len());
        assert_eq!(&declared, &published[0].schema(), "one batch, one layout");
        let original = value_fields(&source);
        let published_fields = value_fields(&published[0]);
        assert_eq!(2, published_fields.columns().len());
        for index in 0..2 {
            assert!(
                Arc::ptr_eq(published_fields.column(index), original.column(index)),
                "the values keep their arrays"
            );
        }
        assert!(
            Arc::ptr_eq(
                published[0].column_by_name(FIELDS_COLUMN).unwrap(),
                source.column_by_name(FIELDS_COLUMN).unwrap()
            ),
            "a frame that renames no field reuses its value fields column"
        );
        assert_eq!(vec![1_000_000, 2_000_000], frame_ticks(&published[0]));
    }

    /// One value field renamed and widened together keeps the new name and the widened ticks.
    #[tokio::test]
    async fn frame_redeclare_renames_and_widens_one_field_together() {
        let source = source_batch();
        let exec = FrameRedeclareExec::try_new(
            source_exec(&source),
            Some("temperature".to_string()),
            Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        )
        .expect("one value field re-declares and widens");
        let declared = frame_schema("temperature");
        assert_eq!(&declared, &exec.schema());

        let published = publish(&exec).await;
        assert_eq!(1, published.len());
        assert_eq!(&declared, &published[0].schema(), "one batch, one layout");
        assert_eq!(vec![1_000_000, 2_000_000], frame_ticks(&published[0]));
    }

    /// The published value field is part of the node's identity: two nodes over the same input
    /// that publish different names are not ordered equal.
    #[test]
    fn frame_redeclare_compares_the_fields_it_publishes() {
        let frame = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                datafusion::common::DFSchema::try_from(frame_schema("humidity")).unwrap(),
            ),
        });
        let plain = FrameRedeclare::try_new(frame.clone(), Some("a".to_string()), None)
            .expect("the fixture frame re-declares");
        let other = FrameRedeclare::try_new(frame.clone(), Some("b".to_string()), None)
            .expect("the fixture frame re-declares");
        let same = FrameRedeclare::try_new(frame, Some("a".to_string()), None)
            .expect("the fixture frame re-declares");

        assert_ne!(plain, other);
        assert_ne!(plain.partial_cmp(&other), Some(std::cmp::Ordering::Equal));
        assert_eq!(plain, same);
        assert_eq!(plain.partial_cmp(&same), Some(std::cmp::Ordering::Equal));
    }

    /// The published unit is part of the node's identity: two nodes that differ only in the unit
    /// they widen into are not ordered equal.
    #[test]
    fn frame_redeclare_compares_the_unit_it_widens_into() {
        let frame = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                datafusion::common::DFSchema::try_from(frame_schema("humidity")).unwrap(),
            ),
        });
        let plain = FrameRedeclare::try_new(frame.clone(), Some("a".to_string()), None)
            .expect("the fixture frame re-declares");
        let widened = FrameRedeclare::try_new(
            frame.clone(),
            Some("a".to_string()),
            Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        )
        .expect("the fixture frame widens");
        let same = FrameRedeclare::try_new(frame, Some("a".to_string()), None)
            .expect("the fixture frame re-declares");

        assert_ne!(plain.partial_cmp(&widened), Some(std::cmp::Ordering::Equal));
        assert_eq!(plain.partial_cmp(&same), Some(std::cmp::Ordering::Equal));
    }
}
