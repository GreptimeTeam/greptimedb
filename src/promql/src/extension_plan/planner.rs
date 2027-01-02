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

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use common_query::series_frame::series_frame_ordering;
use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datatypes::series::SeriesOrdering;
use datatypes::series::frame::{FrameLabelMode, SeriesFrameDeclaration};
use store_api::region_engine::RawLabelSource;
use table::table::scan::{
    AdaptiveScanParallelism, RegionScanExec, SeriesScanExec, assign_partition_ranges,
    series_scan_partitions,
};

use crate::extension_plan::{
    Absent, EmptyMetric, FrameRedeclare, FusedSeries, HistogramFold, InstantManipulate,
    RangeManipulate, RawSeriesSource, RowSeriesSource, RowSeriesSourceExec, ScalarCalculate,
    SeriesDivide, SeriesNormalize, SeriesRepartitionExec, UnionDistinctOn,
};

pub struct PromExtensionPlanner;

#[async_trait]
impl ExtensionPlanner for PromExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(node) = node.as_any().downcast_ref::<SeriesNormalize>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<InstantManipulate>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<RangeManipulate>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<SeriesDivide>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<EmptyMetric>() {
            Ok(Some(node.to_execution_plan(
                session,
                planner,
                planning_ctx,
            )?))
        } else if let Some(node) = node.as_any().downcast_ref::<ScalarCalculate>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())?))
        } else if let Some(node) = node.as_any().downcast_ref::<HistogramFold>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<UnionDistinctOn>() {
            Ok(Some(node.to_execution_plan(
                physical_inputs[0].clone(),
                physical_inputs[1].clone(),
            )))
        } else if let Some(node) = node.as_any().downcast_ref::<Absent>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<FusedSeries>() {
            let config = session.config_options();
            plan_fused_series(
                node,
                physical_inputs,
                config.execution.target_partitions,
                adaptive_scan_parallelism(config),
            )
        } else if let Some(node) = node.as_any().downcast_ref::<FrameRedeclare>() {
            node.to_execution_plan(physical_inputs[0].clone()).map(Some)
        } else if let Some(node) = node.as_any().downcast_ref::<RawSeriesSource>() {
            let config = session.config_options();
            plan_raw_series_source(
                node,
                physical_inputs,
                config.execution.target_partitions,
                adaptive_scan_parallelism(config),
            )
            .map(Some)
        } else if let Some(node) = node.as_any().downcast_ref::<RowSeriesSource>() {
            node.to_execution_plan(physical_inputs[0].clone()).map(Some)
        } else {
            Ok(None)
        }
    }
}

/// The label `__name__` is reported under, which is a column of this node's output but not a tag
/// column of any region.
const METRIC_NAME: &str = "__name__";

/// Whether the session enables adaptive budgeting of the raw-series scan leaves.
fn adaptive_scan_parallelism(config: &ConfigOptions) -> bool {
    config
        .extensions
        .get::<AdaptiveScanParallelism>()
        .is_some_and(|option| option.enabled)
}

/// Builds the physical node of a [`FusedSeries`] over the raw series its inputs can provide.
///
/// The node reads series frames. Below it is either the region scan itself, when the node runs
/// in the region it reads, or an input that already produces explicit-label frames, when the
/// node runs above the regions of several tables and each [`RawSeriesSource`] answered for its own.
/// Anything else in between - a filter, a projection that drops the frame, an exchange - produces a
/// different frame, or no frame at all, and this layer cannot look under it.
///
/// `Ok(None)` is therefore the answer for children that are neither: the logical plan is already
/// fixed and DataFusion reports an unplanned extension node normally. A region scan that is found
/// but refuses the raw path is a different case — the logical route chose this node for this scan
/// and nothing here can undo that choice, because the logical plan is not available — so it is
/// reported as an error that names the reason instead of silently producing no plan.
fn plan_fused_series(
    fused: &FusedSeries,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
    target_partitions: usize,
    adaptive: bool,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    if physical_inputs.len() != fused.children().len() {
        return Err(DataFusionError::Plan(
            "FusedSeries physical child count mismatch".into(),
        ));
    }
    if physical_inputs.is_empty() {
        return fused
            .to_execution_plan_with_parallelism(Vec::new(), target_partitions)
            .map(Some);
    }
    let explicit_inputs = physical_inputs
        .iter()
        .map(normalize_raw_union)
        .collect::<DfResult<Vec<_>>>()?;
    if let Some(inputs) = explicit_inputs
        .iter()
        .map(|input| {
            explicit_label_frame_ordering(input.schema().as_ref())
                .map(|ordering| (Arc::clone(input), RawLabelSource::Explicit, ordering))
        })
        .collect::<Option<Vec<_>>>()
    {
        // The budget sizes scans whose width this plan already fixes. A row source's width follows
        // its child, which the enforcement that runs after planning re-partitions, so those inputs
        // keep the configured width, and the routers the fused node needs are sized for it.
        let compute_partitions = if adaptive && !explicit_inputs.iter().any(row_series_source_below)
        {
            explicit_inputs
                .iter()
                .map(|input| input.properties().output_partitioning().partition_count())
                .max()
                .unwrap_or(1)
                .clamp(1, target_partitions.max(1))
        } else {
            target_partitions
        };
        return fused
            .to_execution_plan_with_parallelism(inputs, compute_partitions)
            .map(Some);
    }
    let Some(scans) = physical_inputs
        .iter()
        .map(|input| input.downcast_ref::<RegionScanExec>())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };

    let binding = fused.binding();
    let Some(metric_name) = binding.metric_name.as_deref() else {
        return Err(DataFusionError::Plan(
            "the FusedSeries node binds no metric name, so the region scan below it cannot be \
             asked for the series of one metric"
                .to_string(),
        ));
    };
    let source_fields = super::fused_series::tree_source_fields(fused.tree())?;
    if source_fields.len() != physical_inputs.len() {
        return Err(DataFusionError::Plan(
            "FusedSeries physical plan source count mismatch".into(),
        ));
    }
    let scan_target_partitions = fused_scan_width(&scans, target_partitions, adaptive);
    let mut series_inputs = Vec::with_capacity(scans.len());
    for (scan, field_names) in scans.into_iter().zip(source_fields) {
        let projected;
        let tags: &[String] =
            if physical_inputs.len() == 1 && scan.supports_partial_label_projection() {
                let schema = scan.schema();
                let scan_names = schema
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<HashSet<_>>();
                projected = binding
                    .tags
                    .iter()
                    .filter(|tag| tag.as_str() != METRIC_NAME && scan_names.contains(tag.as_str()))
                    .cloned()
                    .collect::<Vec<_>>();
                if !FusedSeries::local_projection_ok(fused.tree(), &binding.tags, &projected) {
                    return Err(DataFusionError::Plan("required labels missing".into()));
                }
                &projected
            } else {
                &binding.tags
            };
        let series_scan = series_scan(
            scan,
            metric_name,
            tags,
            &field_names,
            scan_target_partitions,
        )?;
        series_inputs.push((
            series_scan.clone() as Arc<dyn ExecutionPlan>,
            series_scan.label_source().clone(),
            series_scan.raw_series_ordering(),
        ));
    }
    fused
        .to_execution_plan_with_parallelism(series_inputs, scan_target_partitions)
        .map(Some)
}

/// Whether a [`RowSeriesSourceExec`] cuts this explicit input into series somewhere below it.
///
/// Such a node hands its child's width on, and that child asks the optimizer for its rows
/// partitioned by the tag columns, so the width the node reports while this plan is built is not
/// the width the enforcement after planning leaves it with: the plan would read one of the input's
/// partitions, and a matching or state input would be refused when the optimizer rebuilds the node
/// above the widened child. The walk stops at the first row source and at a router, which keeps its
/// own width, so it never enters the rows below either of them.
fn row_series_source_below(input: &Arc<dyn ExecutionPlan>) -> bool {
    let mut found = false;
    // Visiting an execution plan has no fallible step of its own.
    let _ = input.apply(|node| {
        if node.is::<RowSeriesSourceExec>() {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(if node.is::<SeriesRepartitionExec>() {
            TreeNodeRecursion::Jump
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

/// Builds the region half of a [`RawSeriesSource`]: the region's raw-series leaf for its binding.
///
/// The node only means something over the region scan it binds, so any other child is an error
/// rather than a plan another planner could build.
fn plan_raw_series_source(
    source: &RawSeriesSource,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
    target_partitions: usize,
    adaptive: bool,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    if source.names_from_scan() && !source.restores_bound_names() {
        return Err(DataFusionError::Plan(format!(
            "RawSeriesSource for metric {:?} names its series after the logical tables its scan \
             reads, and this plan names none of them",
            source.metric_name()
        )));
    }
    let [input] = physical_inputs else {
        return Err(DataFusionError::Plan(
            "RawSeriesSource requires exactly one physical input".into(),
        ));
    };
    let Some(scan) = input.downcast_ref::<RegionScanExec>() else {
        return Err(DataFusionError::Plan(format!(
            "RawSeriesSource for metric {:?} must be planned over a region scan, got {}",
            source.metric_name(),
            input.name()
        )));
    };
    let partition_count = series_scan_width(scan, target_partitions, adaptive);
    let series_scan = series_scan(
        scan,
        source.metric_name(),
        source.tags(),
        source.fields(),
        partition_count,
    )?;
    source.merged_by_label_set(source.to_per_series_execution_plan(series_scan)?)
}

/// The width used to prepare an unassigned raw-series scan.
fn series_scan_width(scan: &RegionScanExec, target_partitions: usize, adaptive: bool) -> usize {
    let target_partitions = target_partitions.max(1);
    if adaptive && !scan.is_partition_set() {
        series_scan_partitions(
            &scan.get_partition_ranges(),
            scan.num_sst_files(),
            target_partitions,
        )
    } else {
        target_partitions
    }
}

/// The width shared by every direct source of a fused node.
fn fused_scan_width(scans: &[&RegionScanExec], target_partitions: usize, adaptive: bool) -> usize {
    scans
        .iter()
        .map(|scan| series_scan_width(scan, target_partitions, adaptive))
        .max()
        .unwrap_or_else(|| target_partitions.max(1))
}

/// The raw-series leaf of a region scan bound to one metric.
///
/// The leaf needs a prepared scan: range assignment runs after physical planning and cannot see a
/// `SeriesScanExec`. Preparation keeps the scan's parallel layout, and the series-producer contract
/// guarantees that one series stays in one scan partition.
fn series_scan(
    scan: &RegionScanExec,
    metric_name: &str,
    tags: &[String],
    fields: &[String],
    partition_count: usize,
) -> DfResult<Arc<SeriesScanExec>> {
    let partition_count = partition_count.max(1);
    let scan = if scan.is_partition_set() {
        Arc::new(scan.clone())
    } else {
        let partitions = assign_partition_ranges(scan.get_partition_ranges(), partition_count);
        Arc::new(
            scan.with_new_partitions(partitions, partition_count)
                .map_err(|error| DataFusionError::External(error.into_inner()))?,
        )
    };
    // `__name__` is the metric name rather than a column of the region, so it is not one of the
    // logical tags the scan is asked to decode; the frame names each series' own metric.
    let logical_tags = tags
        .iter()
        .filter(|tag| tag.as_str() != METRIC_NAME)
        .cloned()
        .collect::<Vec<_>>();
    scan.try_to_named_series_scan(metric_name, &logical_tags, fields)?
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "the region scan could not serve a raw series frame for metric {metric_name:?}: \
                 the scanner refused the raw series path for this scan"
            ))
        })
}

/// The ordering an input declares when it produces raw frames that carry their own labels.
/// Restate a raw union's ordering as the weakest guarantee its members make.
///
/// `UnionExec` reports the frame metadata of its last child, so a fragmented member beside one
/// whose series are complete can look contiguous, and the fused node would skip the reconciliation
/// of the fragments. The union itself is not rewritten; only the declaration on this edge is
/// lowered, and the fused node's own interleaved-input path inserts the router.
fn normalize_raw_union(input: &Arc<dyn ExecutionPlan>) -> DfResult<Arc<dyn ExecutionPlan>> {
    let Some(union) = input.downcast_ref::<UnionExec>() else {
        return Ok(Arc::clone(input));
    };
    if explicit_label_frame_ordering(input.schema().as_ref()) != Some(SeriesOrdering::Contiguous)
        || weakest_union_ordering(union) != SeriesOrdering::Interleaved
    {
        return Ok(Arc::clone(input));
    }
    let mut metadata = input.schema().metadata().clone();
    metadata.insert(RAW_SERIES_ORDERING_KEY.into(), "interleaved".into());
    let schema = Arc::new(Schema::new_with_metadata(
        input.schema().fields().clone(),
        metadata,
    ));
    let exprs = input
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            (
                Arc::new(Column::new(field.name(), index)) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs,
        Arc::clone(input),
        schema.as_ref(),
    )?))
}

/// The schema metadata key a frame's ordering is declared under; see
/// [`common_query::series_frame`].
const RAW_SERIES_ORDERING_KEY: &str = "greptime.series.ordering";

/// The weakest ordering any member of this union declares. A member that is itself a union is
/// asked the same question; a member that already reconciles keeps its own guarantee.
fn weakest_union_ordering(union: &UnionExec) -> SeriesOrdering {
    union
        .children()
        .iter()
        .map(|child| match child.downcast_ref::<UnionExec>() {
            Some(nested) => weakest_union_ordering(nested),
            None => explicit_label_frame_ordering(child.schema().as_ref())
                .unwrap_or(SeriesOrdering::Contiguous),
        })
        .find(|ordering| *ordering == SeriesOrdering::Interleaved)
        .unwrap_or(SeriesOrdering::Contiguous)
}

fn explicit_label_frame_ordering(schema: &Schema) -> Option<SeriesOrdering> {
    let declaration = SeriesFrameDeclaration::parse(schema).ok()?;
    if declaration.labels() != FrameLabelMode::Explicit {
        return None;
    }
    series_frame_ordering(schema).ok()
}

#[cfg(test)]
mod tests {
    use std::fmt::{self, Formatter};
    use std::sync::Arc;

    use common_error::ext::BoxedError;
    use common_query::series_frame::{
        raw_series_frame_schema_with_ordering, series_frame_ordering,
    };
    use common_recordbatch::{EmptyRecordBatchStream, SendableRecordBatchStream};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::replace_children_if_necessary;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
    use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner};
    use datafusion::prelude::SessionContext;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, SchemaRef as DatatypesSchemaRef};
    use datatypes::series::SeriesOrdering;
    use datatypes::series::samples::{FieldSpec, SeriesSchema};
    use datatypes::series::time::{EvalGrid, GridSpec};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
    use store_api::region_engine::{
        PartitionRange, PrepareRequest, QueryScanContext, RegionScanner, ScannerProperties,
    };
    use store_api::storage::{RegionId, ScanRequest};
    use table::table::scan::{AdaptiveScanParallelism, RegionScanExec};

    use super::{
        METRIC_NAME, PromExtensionPlanner, SeriesScanExec, fused_scan_width, normalize_raw_union,
        plan_fused_series, plan_raw_series_source, series_scan_width,
    };
    use crate::extension_plan::{
        FusedSeries, FusedSeriesBinding, RowSeriesSource, SeriesRepartitionExec, SeriesRouting,
    };
    use crate::native::plan::{
        BoundInput, BoundInstant, InstantValue, NativeExpr, NativeNode, NativeTree, NativeType,
    };

    fn raw_frame(ordering: SeriesOrdering) -> Arc<datafusion::arrow::datatypes::Schema> {
        let series = SeriesSchema {
            fields: vec![FieldSpec {
                name: Arc::from("val"),
            }]
            .into(),
            eval_grid: None,
        };
        raw_series_frame_schema_with_ordering(
            &series,
            &store_api::region_engine::RawLabelSource::Explicit,
            ordering,
        )
        .expect("a raw schema declares an explicit-label frame")
    }

    fn union(children: &[SeriesOrdering]) -> Arc<dyn ExecutionPlan> {
        let children = children
            .iter()
            .map(|ordering| {
                Arc::new(EmptyExec::new(raw_frame(*ordering))) as Arc<dyn ExecutionPlan>
            })
            .collect::<Vec<_>>();
        UnionExec::try_new(children).expect("two framed children")
    }

    /// A union reports the ordering of its last child. The declaration this edge hands to the
    /// fused node must instead be the weakest of the members, in either order, and must stay the
    /// union's own when every member is complete.
    #[test]
    fn raw_union_declaration_lowers_to_the_weakest_member() {
        for members in [
            vec![SeriesOrdering::Interleaved, SeriesOrdering::Contiguous],
            vec![SeriesOrdering::Contiguous, SeriesOrdering::Interleaved],
        ] {
            let union = union(&members);
            assert_eq!(
                series_frame_ordering(union.schema().as_ref()).unwrap(),
                *members.last().unwrap(),
                "the union itself keeps its last child's declaration"
            );
            let normalized =
                normalize_raw_union(&Arc::clone(&union)).expect("a raw union normalizes");
            assert_eq!(
                series_frame_ordering(normalized.schema().as_ref()).unwrap(),
                SeriesOrdering::Interleaved,
                "the fused edge sees the weakest member"
            );
        }

        let union = union(&[SeriesOrdering::Contiguous, SeriesOrdering::Contiguous]);
        let normalized = normalize_raw_union(&(Arc::clone(&union) as Arc<dyn ExecutionPlan>))
            .expect("a raw union normalizes");
        assert_eq!(
            series_frame_ordering(normalized.schema().as_ref()).unwrap(),
            SeriesOrdering::Contiguous,
            "nothing is lowered when every member is complete"
        );
    }

    fn region_metadata() -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                semantic_type: api::v1::SemanticType::Timestamp,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
                semantic_type: api::v1::SemanticType::Field,
                column_id: 2,
            })
            .primary_key(vec![]);
        Arc::new(builder.build().expect("the fixture metadata is valid"))
    }

    /// The scanner of [`bare_region_scan`], which never answers a chunk here.
    #[derive(Debug)]
    struct BareScanner {
        metadata: RegionMetadataRef,
        properties: ScannerProperties,
    }

    impl DisplayAs for BareScanner {
        fn fmt_as(&self, _format: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
            write!(f, "BareScanner")
        }
    }

    impl RegionScanner for BareScanner {
        fn name(&self) -> &str {
            "BareScanner"
        }

        fn properties(&self) -> &ScannerProperties {
            &self.properties
        }

        fn schema(&self) -> DatatypesSchemaRef {
            Arc::clone(&self.metadata.schema)
        }

        fn metadata(&self) -> RegionMetadataRef {
            Arc::clone(&self.metadata)
        }

        fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
            self.properties.prepare(request);
            Ok(())
        }

        fn scan_partition(
            &self,
            _ctx: &QueryScanContext,
            _metrics: &ExecutionPlanMetricsSet,
            _partition: usize,
        ) -> Result<SendableRecordBatchStream, BoxedError> {
            Ok(Box::pin(EmptyRecordBatchStream::new(Arc::clone(
                &self.metadata.schema,
            ))))
        }

        fn raw_series_schema(
            &self,
            _label_source: &store_api::region_engine::RawLabelSource,
        ) -> Result<Option<Arc<SeriesSchema>>, BoxedError> {
            Ok(Some(Arc::new(SeriesSchema {
                fields: vec![FieldSpec {
                    name: Arc::from("val"),
                }]
                .into(),
                eval_grid: None,
            })))
        }

        fn raw_series_has_explicit_labels(
            &self,
            _label_source: &store_api::region_engine::RawLabelSource,
        ) -> Result<bool, BoxedError> {
            Ok(true)
        }

        fn set_logical_region(&mut self, logical_region: bool) {
            self.properties.set_logical_region(logical_region);
        }

        fn set_query_load_region_id(&mut self, region_id: RegionId) {
            self.properties.set_query_load_region_id(region_id);
        }

        fn has_predicate_without_region(&self) -> bool {
            true
        }

        fn add_dyn_filter_to_predicate(
            &mut self,
            filter_exprs: Vec<Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
        ) -> Vec<bool> {
            vec![false; filter_exprs.len()]
        }
    }

    /// A bare region scan: the input of a node that runs inside the region it reads.
    fn bare_region_scan() -> Arc<dyn ExecutionPlan> {
        let scanner = BareScanner {
            metadata: region_metadata(),
            properties: ScannerProperties::default(),
        };
        Arc::new(
            RegionScanExec::new(Box::new(scanner), ScanRequest::default(), None)
                .expect("the fixture scanner scans"),
        )
    }

    /// One range of `num_rows` rows.
    fn range(num_rows: usize) -> PartitionRange {
        PartitionRange {
            num_rows,
            ..Default::default()
        }
    }

    /// An unassigned scan with `ranges` and `num_sst_files` distinct files.
    fn region_scan_with(ranges: Vec<PartitionRange>, num_sst_files: usize) -> Arc<RegionScanExec> {
        let total_rows = ranges
            .iter()
            .map(|range| range.num_rows)
            .fold(0usize, usize::saturating_add);
        let properties = ScannerProperties::new(vec![ranges], false, total_rows)
            .with_num_sst_files(num_sst_files);
        let scanner = BareScanner {
            metadata: region_metadata(),
            properties,
        };
        Arc::new(
            RegionScanExec::new(Box::new(scanner), ScanRequest::default(), None)
                .expect("the fixture scanner scans"),
        )
    }

    /// The same fixture scan with its partitions already assigned.
    fn assigned_region_scan(partitions: usize) -> Arc<RegionScanExec> {
        let scan = region_scan_with(vec![range(64)], 1);
        let mut ranges = vec![Vec::new(); partitions];
        ranges[0] = scan.get_partition_ranges();
        Arc::new(
            scan.with_new_partitions(ranges, partitions)
                .expect("the fixture scan accepts partitions"),
        )
    }

    /// The compiled tree a region-local node runs: one source, evaluated on the statement grid.
    fn one_source_tree() -> (NativeTree, Arc<EvalGrid>) {
        let grid = Arc::new(
            EvalGrid::try_new(GridSpec::try_new(0, 60_000, 2).expect("the grid spec is legal"))
                .expect("the grid is legal"),
        );
        let samples = NativeType::Samples(Arc::new(SeriesSchema {
            fields: vec![FieldSpec {
                name: Arc::from("val"),
            }]
            .into(),
            eval_grid: Some(Arc::clone(&grid)),
        }));
        let tree = NativeTree::try_new(NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: samples.clone(),
                source_index: 0,
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output: samples,
        })
        .expect("the fixture tree is legal");
        (tree, grid)
    }

    /// The narrowed admission guard's premise: the bare-scan arm still needs the binding's own
    /// metric name, because it asks a region scan for the series of that one metric.
    ///
    /// A discovered selector never reaches that arm - its prepared input is a `Union` of raw sources
    /// that each name the metric they read - so this refusal only has to hold for a scan.
    #[test]
    fn a_bare_region_scan_without_a_bound_metric_name_is_refused() {
        let (tree, grid) = one_source_tree();
        let node = FusedSeries::try_new(
            Arc::from(r#"absent_over_time({job="api"}[5m])"#),
            tree,
            FusedSeriesBinding {
                grid,
                metric_name: None,
                time_index: "time".to_string(),
                tags: vec![METRIC_NAME.to_string()],
            },
            vec![LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(
                    DFSchema::try_from(raw_frame(SeriesOrdering::Contiguous).as_ref().clone())
                        .expect("the frame is a legal schema"),
                ),
            })],
            Arc::new(
                DFSchema::try_from(datafusion::arrow::datatypes::Schema::new(vec![
                    datafusion::arrow::datatypes::Field::new(
                        "val",
                        datafusion::arrow::datatypes::DataType::Float64,
                        true,
                    ),
                ]))
                .expect("the output is a legal schema"),
            ),
        )
        .expect("one source binds one child");
        assert_eq!(1, node.children().len(), "the node has its one input");
        let error = plan_fused_series(&node, &[bare_region_scan()], 4, false)
            .expect_err("a region scan has no series to answer without the bound name");
        assert!(
            error.to_string().contains("binds no metric name"),
            "the refusal names what is missing: {error}"
        );
    }

    /// A source that names its series after its scan has no names until someone resolves them, so
    /// a plan that reaches this planner without them is refused rather than run on the placeholder.
    #[test]
    fn scan_named_source_without_resolved_names_is_refused() {
        let source = crate::extension_plan::RawSeriesSource::try_new(
            Arc::from("cpu"),
            vec![],
            vec!["val".to_string()],
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(DFSchema::empty()),
            }),
        )
        .expect("the source declares its frame")
        .with_names_from_scan();
        let child: Arc<dyn ExecutionPlan> = region_scan_with(vec![range(64)], 1);

        let error = plan_raw_series_source(&source, &[child], 4, false)
            .expect_err("the names of the scan are not resolved");
        assert!(
            error.to_string().contains("names none of them"),
            "the refusal names what is missing: {error}"
        );
    }

    #[tokio::test]
    async fn adaptive_option_changes_raw_series_scan_width() {
        let input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        });
        let source = crate::extension_plan::RawSeriesSource::try_new(
            Arc::from("cpu"),
            vec![],
            vec!["val".to_string()],
            input,
        )
        .unwrap();
        let planner = DefaultPhysicalPlanner::default();

        for (adaptive, expected) in [(false, 8), (true, 3)] {
            let child = region_scan_with(vec![range(64)], 1) as Arc<dyn ExecutionPlan>;
            let mut option = AdaptiveScanParallelism::default();
            option.enabled = adaptive;
            let mut config = datafusion::prelude::SessionConfig::new();
            config.options_mut().execution.target_partitions = 8;
            config.options_mut().extensions.insert(option);
            let session = SessionContext::new_with_config(config);
            let plan = PromExtensionPlanner
                .plan_extension(
                    &planner,
                    &source,
                    &[],
                    &[child],
                    &session.state(),
                    &PhysicalPlanningContext::default(),
                )
                .await
                .unwrap()
                .unwrap();
            let mut node = plan;
            let width = loop {
                if let Some(scan) = node.downcast_ref::<SeriesScanExec>() {
                    break scan.properties().output_partitioning().partition_count();
                }
                let children = node.children();
                let [child] = children.as_slice() else {
                    panic!("raw source plan has no single series scan child");
                };
                node = Arc::clone(child);
            };
            assert_eq!(expected, width);
        }
    }

    fn raw_instant_fused(grid_len: u64) -> FusedSeries {
        let grid = Arc::new(
            EvalGrid::try_deferred(GridSpec::try_new(0, 60_000, grid_len).unwrap()).unwrap(),
        );
        let fields: Arc<[FieldSpec]> = Arc::from([FieldSpec {
            name: Arc::from("val"),
        }]);
        let raw = NativeType::Samples(Arc::new(SeriesSchema {
            fields: Arc::clone(&fields),
            eval_grid: None,
        }));
        let evaluated = NativeType::Samples(Arc::new(SeriesSchema {
            fields,
            eval_grid: Some(Arc::clone(&grid)),
        }));
        let tree = NativeTree::try_new(NativeNode {
            expr: NativeExpr::Instant {
                input: Box::new(NativeNode {
                    expr: NativeExpr::Input(BoundInput {
                        output: raw.clone(),
                        source_index: 0,
                        ordering: SeriesOrdering::Contiguous,
                        time_unit: Default::default(),
                    }),
                    output: raw,
                }),
                op: BoundInstant {
                    lookback_ms: 0,
                    offset_ms: 0,
                    at_ms: None,
                    value: InstantValue::Sample,
                    output_grid: Arc::clone(&grid),
                },
            },
            output: evaluated,
        })
        .expect("raw samples bind an instant selector");
        let child = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from(raw_frame(SeriesOrdering::Contiguous).as_ref().clone())
                    .expect("the frame schema is legal"),
            ),
        });
        let output = Schema::new(vec![
            Field::new("val", DataType::Float64, true),
            Field::new(METRIC_NAME, DataType::Utf8, true),
            Field::new(
                "time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]);
        FusedSeries::try_new(
            Arc::from("cpu"),
            tree,
            FusedSeriesBinding {
                grid,
                metric_name: Some(Arc::from("cpu")),
                time_index: "time".to_string(),
                tags: vec![METRIC_NAME.to_string()],
            },
            vec![child],
            Arc::new(DFSchema::try_from(output).expect("the output schema is legal")),
        )
        .expect("the node binds one explicit raw input")
    }

    #[test]
    fn adaptive_fused_explicit_raw_keeps_input_width_without_router() {
        for grid_len in [2, 8192] {
            let node = raw_instant_fused(grid_len);
            let input =
                Arc::new(EmptyExec::new(raw_frame(SeriesOrdering::Contiguous)).with_partitions(3))
                    as Arc<dyn ExecutionPlan>;
            let plan = plan_fused_series(&node, &[Arc::clone(&input)], 8, true)
                .expect("the explicit frame is supported")
                .expect("the fused plan is built");
            assert_eq!(3, plan.properties().output_partitioning().partition_count());
            assert!(
                plan.children()[0]
                    .downcast_ref::<SeriesRepartitionExec>()
                    .is_none()
            );
            assert!(Arc::ptr_eq(plan.children()[0], &input));
        }
    }

    #[test]
    fn adaptive_fused_explicit_interleaved_raw_still_routes() {
        let node = raw_instant_fused(2);
        let input =
            Arc::new(EmptyExec::new(raw_frame(SeriesOrdering::Interleaved)).with_partitions(3))
                as Arc<dyn ExecutionPlan>;
        let plan = plan_fused_series(&node, &[Arc::clone(&input)], 8, true)
            .expect("the explicit frame is supported")
            .expect("the fused plan is built");
        assert_eq!(3, plan.properties().output_partitioning().partition_count());
        let children = plan.children();
        let router = children[0]
            .downcast_ref::<SeriesRepartitionExec>()
            .expect("interleaved inputs require routing");
        assert_eq!(3, router.outputs());
        assert_eq!(&SeriesRouting::RawPrimaryKey, router.routing_policy());
        assert!(Arc::ptr_eq(router.children()[0], &input));
    }

    /// A real `RowSeriesSource` node over the rows of one table, read in `partitions` partitions.
    ///
    /// The node hands the scan's width on, and the scan is the child the optimizer re-partitions
    /// by the tag columns after this node was planned.
    fn row_source(partitions: usize) -> (Arc<dyn ExecutionPlan>, Arc<Schema>) {
        let rows = Arc::new(Schema::new(vec![
            Field::new(
                "time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("job", DataType::Utf8, true),
            Field::new("val", DataType::Float64, true),
        ]));
        let logical = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from(rows.as_ref().clone()).expect("the rows are a legal schema"),
            ),
        });
        let source = RowSeriesSource::try_new(
            Arc::from("cpu"),
            vec!["job".to_string()],
            "time".to_string(),
            vec!["val".to_string()],
            logical,
        )
        .expect("the row source binds one tag and one field");
        let scan = Arc::new(EmptyExec::new(Arc::clone(&rows)).with_partitions(partitions))
            as Arc<dyn ExecutionPlan>;
        let input = source
            .to_execution_plan(scan)
            .expect("the row source plans over the rows it reads");
        (input, rows)
    }

    /// A row source's width is its child's, and the rows below it are re-partitioned by the tag
    /// columns after this plan is built. The fused node is planned at the configured width with
    /// the router that holds it, so widening those rows changes neither what it reads nor its own
    /// width.
    #[test]
    fn adaptive_fused_row_source_keeps_the_configured_width() {
        let node = raw_instant_fused(2);
        let (input, rows) = row_source(1);
        let plan = plan_fused_series(&node, &[Arc::clone(&input)], 8, true)
            .expect("the row source frame is supported")
            .expect("the fused plan is built");
        assert_eq!(8, plan.properties().output_partitioning().partition_count());
        let router = Arc::clone(plan.children()[0]);
        let routing = router
            .downcast_ref::<SeriesRepartitionExec>()
            .expect("the row source's width is fixed by a router");
        assert_eq!(8, routing.outputs());
        assert_eq!(&SeriesRouting::RawPrimaryKey, routing.routing_policy());
        assert!(Arc::ptr_eq(routing.children()[0], &input));

        let widened = Arc::new(EmptyExec::new(rows).with_partitions(4)) as Arc<dyn ExecutionPlan>;
        let row_source = replace_children_if_necessary(input, vec![widened])
            .expect("the row source follows its rows");
        let router = replace_children_if_necessary(router, vec![row_source])
            .expect("the router keeps its own width");
        let rebuilt = replace_children_if_necessary(plan, vec![router])
            .expect("the fused node was planned for rows the optimizer re-partitions");
        assert_eq!(
            8,
            rebuilt.properties().output_partitioning().partition_count()
        );
    }

    #[test]
    fn nonadaptive_fused_explicit_raw_routes_to_configured_width() {
        let node = raw_instant_fused(2);
        let input =
            Arc::new(EmptyExec::new(raw_frame(SeriesOrdering::Contiguous)).with_partitions(3))
                as Arc<dyn ExecutionPlan>;
        let plan = plan_fused_series(&node, &[Arc::clone(&input)], 8, false)
            .expect("the explicit frame is supported")
            .expect("the fused plan is built");
        assert_eq!(8, plan.properties().output_partitioning().partition_count());
        let children = plan.children();
        let router = children[0]
            .downcast_ref::<SeriesRepartitionExec>()
            .expect("the explicit width requires routing");
        assert_eq!(8, router.outputs());
        assert_eq!(&SeriesRouting::RawPrimaryKey, router.routing_policy());
        assert!(Arc::ptr_eq(router.children()[0], &input));
    }

    #[test]
    fn adaptive_width_only_changes_unassigned_series_scans() {
        let scan = region_scan_with(vec![range(64)], 1);
        assert_eq!(8, series_scan_width(&scan, 8, false));
        assert_eq!(3, series_scan_width(&scan, 8, true));

        let assigned = assigned_region_scan(2);
        assert_eq!(8, series_scan_width(&assigned, 8, true));

        let mut unknown = range(64);
        unknown.num_rows_unknown = true;
        let unknown_scan = region_scan_with(vec![unknown], 1);
        assert_eq!(8, series_scan_width(&unknown_scan, 8, true));
    }

    #[test]
    fn adaptive_fused_width_is_the_widest_budget_and_keeps_assigned_scans() {
        let small = region_scan_with(vec![range(8)], 1);
        let wider = region_scan_with(vec![range(64)], 2);
        assert_eq!(1, series_scan_width(&small, 8, true));
        assert_eq!(3, series_scan_width(&wider, 8, true));
        assert_eq!(3, fused_scan_width(&[&small, &wider], 8, true));
        assert_eq!(8, fused_scan_width(&[&small, &wider], 8, false));

        let assigned = assigned_region_scan(2);
        assert_eq!(8, fused_scan_width(&[&small, &assigned], 8, true));
    }
}
