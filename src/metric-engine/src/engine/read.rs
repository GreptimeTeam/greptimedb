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

use api::v1::SemanticType;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_telemetry::{debug, error, tracing};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{self, Expr, Operator};
use snafu::{OptionExt, ResultExt};
use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
use store_api::metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME;
use store_api::region_engine::{RegionEngine, RegionScannerRef};
use store_api::sketch::{SketchReader, SketchRequest, SketchResponse};
use store_api::storage::{MetadataTagScan, RegionId, ScanRequest, SequenceNumber};

use crate::engine::{MetricEngine, MetricEngineInner};
use crate::error::{
    InvalidMetadataSnafu, InvalidRequestSnafu, LogicalRegionNotFoundSnafu, MitoReadOperationSnafu,
    Result,
};
use crate::metrics::MITO_OPERATION_ELAPSED;
use crate::utils;

#[async_trait::async_trait]
impl SketchReader for MetricEngine {
    async fn query(
        &self,
        region_id: RegionId,
        request: SketchRequest,
    ) -> std::result::Result<SketchResponse, BoxedError> {
        self.physical_sketch_reader(region_id)?
            .query(utils::to_data_region_id(region_id), request)
            .await
    }
}

impl MetricEngine {
    fn physical_sketch_reader(
        &self,
        region_id: RegionId,
    ) -> std::result::Result<&dyn SketchReader, BoxedError> {
        if !self.inner.is_physical_region(region_id) {
            return Err(BoxedError::new(PlainError::new(
                "sketch reads require a physical metric region".to_string(),
                StatusCode::Unsupported,
            )));
        }
        self.inner.mito.sketch_reader().ok_or_else(|| {
            BoxedError::new(PlainError::new(
                "sketch reader is unavailable".to_string(),
                StatusCode::Unsupported,
            ))
        })
    }
}

impl MetricEngineInner {
    #[tracing::instrument(skip_all)]
    pub async fn read_region(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<RegionScannerRef> {
        let is_reading_physical_region = self.is_physical_region(region_id);

        if is_reading_physical_region {
            debug!(
                "Metric region received read request {request:?} on physical region {region_id:?}"
            );
            self.read_physical_region(region_id, request).await
        } else {
            self.read_logical_region(region_id, request).await
        }
    }

    /// Proxy the read request to underlying physical region (mito engine).
    async fn read_physical_region(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<RegionScannerRef> {
        let _timer = MITO_OPERATION_ELAPSED
            .with_label_values(&["read_physical"])
            .start_timer();

        // PromQL scans physical regions with a table-ID filter to access `__tsid`.
        let logical_region = request
            .filters
            .iter()
            .flat_map(logical_expr::utils::split_conjunction)
            .any(|expr| {
                let Expr::BinaryExpr(expr) = expr else {
                    return false;
                };
                expr.op == Operator::Eq
                    && matches!(
                        (expr.left.as_ref(), expr.right.as_ref()),
                        (Expr::Column(column), Expr::Literal(ScalarValue::UInt32(Some(_)), _))
                            | (Expr::Literal(ScalarValue::UInt32(Some(_)), _), Expr::Column(column))
                            if column.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME
                    )
            });
        let mut scanner = self
            .mito
            .handle_query(region_id, request)
            .await
            .context(MitoReadOperationSnafu)?;
        scanner.set_logical_region(logical_region);

        Ok(scanner)
    }

    async fn read_logical_region(
        &self,
        logical_region_id: RegionId,
        request: ScanRequest,
    ) -> Result<RegionScannerRef> {
        let _timer = MITO_OPERATION_ELAPSED
            .with_label_values(&["read"])
            .start_timer();

        let physical_region_id = self.get_physical_region_id(logical_region_id).await?;
        let data_region_id = utils::to_data_region_id(physical_region_id);
        let request = self
            .transform_request(physical_region_id, logical_region_id, request)
            .await?;
        let mut scanner = self
            .mito
            .handle_query(data_region_id, request)
            .await
            .context(MitoReadOperationSnafu)?;
        scanner.set_logical_region(true);
        scanner.set_query_load_region_id(data_region_id);

        Ok(scanner)
    }

    pub async fn get_last_seq_num(&self, region_id: RegionId) -> Result<SequenceNumber> {
        let region_id = if self.is_physical_region(region_id) {
            region_id
        } else {
            let physical_region_id = self.get_physical_region_id(region_id).await?;
            utils::to_data_region_id(physical_region_id)
        };
        self.mito
            .get_committed_sequence(region_id)
            .await
            .context(MitoReadOperationSnafu)
    }

    pub async fn load_region_metadata(&self, region_id: RegionId) -> Result<RegionMetadataRef> {
        let is_reading_physical_region =
            self.state.read().unwrap().exist_physical_region(region_id);

        if is_reading_physical_region {
            self.mito
                .get_metadata(region_id)
                .await
                .context(MitoReadOperationSnafu)
        } else {
            let physical_region_id = self.get_physical_region_id(region_id).await?;
            self.logical_region_metadata(physical_region_id, region_id)
                .await
        }
    }

    /// Returns true if it's a physical region.
    pub fn is_physical_region(&self, region_id: RegionId) -> bool {
        self.state.read().unwrap().exist_physical_region(region_id)
    }

    async fn get_physical_region_id(&self, logical_region_id: RegionId) -> Result<RegionId> {
        let state = &self.state.read().unwrap();
        state
            .get_physical_region_id(logical_region_id)
            .with_context(|| {
                error!("Trying to read an nonexistent region {logical_region_id}");
                LogicalRegionNotFoundSnafu {
                    region_id: logical_region_id,
                }
            })
    }

    /// Transform the [ScanRequest] from logical region to physical data region.
    async fn transform_request(
        &self,
        physical_region_id: RegionId,
        logical_region_id: RegionId,
        mut request: ScanRequest,
    ) -> Result<ScanRequest> {
        // transform projection
        let physical_projection = match request.projection.as_ref() {
            Some(projection) => {
                self.transform_projection(physical_region_id, logical_region_id, projection)
                    .await?
            }
            None => {
                self.default_projection(physical_region_id, logical_region_id)
                    .await?
            }
        };

        // Rewrite the projection from logical-region schema indices to
        // physical-region schema indices.
        request.projection = Some(physical_projection);

        request
            .filters
            .push(self.table_id_filter(logical_region_id));

        if let Some(MetadataTagScan::Physical) = request.metadata_tag_scan {
            request.metadata_tag_scan =
                Some(MetadataTagScan::Logical(logical_region_id.table_id()));
        }

        Ok(request)
    }

    /// Generate a filter on the table id column.
    fn table_id_filter(&self, logical_region_id: RegionId) -> Expr {
        logical_expr::col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
            .eq(logical_expr::lit(logical_region_id.table_id()))
    }

    /// Transform the projection from logical region to physical region.
    ///
    /// This method will not preserve internal columns.
    pub async fn transform_projection(
        &self,
        physical_region_id: RegionId,
        logical_region_id: RegionId,
        origin_projection: &[usize],
    ) -> Result<Vec<usize>> {
        // project on logical columns
        let all_logical_columns = self
            .load_logical_columns(physical_region_id, logical_region_id)
            .await?;
        let projected_logical_names = origin_projection
            .iter()
            .map(|&index| {
                all_logical_columns
                    .get(index)
                    .map(|column| column.column_schema.name.as_str())
                    .with_context(|| InvalidRequestSnafu {
                        region_id: logical_region_id,
                        reason: format!("projection index {index} is out of bounds"),
                    })
            })
            .collect::<Result<Vec<_>>>()?;

        // generate physical projection
        let mut physical_projection = Vec::with_capacity(origin_projection.len());
        let physical_metadata = self
            .data_region
            .physical_metadata(physical_region_id)
            .await?;

        for name in projected_logical_names {
            // Safety: logical columns is a strict subset of physical columns
            physical_projection.push(physical_metadata.column_index_by_name(name).unwrap());
        }

        Ok(physical_projection)
    }

    /// Default projection for a logical region. Includes non-internal columns
    pub async fn default_projection(
        &self,
        physical_region_id: RegionId,
        logical_region_id: RegionId,
    ) -> Result<Vec<usize>> {
        let logical_columns = self
            .load_logical_columns(physical_region_id, logical_region_id)
            .await?;
        let mut projection = Vec::with_capacity(logical_columns.len());
        let physical_metadata = self
            .data_region
            .physical_metadata(physical_region_id)
            .await?;
        for col in logical_columns.iter() {
            // Safety: logical columns is a strict subset of physical columns
            projection.push(
                physical_metadata
                    .column_index_by_name(&col.column_schema.name)
                    .unwrap(),
            );
        }

        Ok(projection)
    }

    pub async fn logical_region_metadata(
        &self,
        physical_region_id: RegionId,
        logical_region_id: RegionId,
    ) -> Result<RegionMetadataRef> {
        let logical_columns = self
            .load_logical_columns(physical_region_id, logical_region_id)
            .await?;

        let primary_keys = logical_columns
            .iter()
            .filter_map(|col| {
                if col.semantic_type == SemanticType::Tag {
                    Some(col.column_id)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        let mut logical_metadata_builder = RegionMetadataBuilder::new(logical_region_id);
        for col in logical_columns.iter() {
            logical_metadata_builder.push_column_metadata(ColumnMetadata::clone(col));
        }
        logical_metadata_builder.primary_key(primary_keys);
        let logical_metadata = logical_metadata_builder
            .build()
            .context(InvalidMetadataSnafu)?;

        Ok(Arc::new(logical_metadata))
    }
}

#[cfg(test)]
impl MetricEngineInner {
    pub async fn scan_to_stream(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<common_recordbatch::SendableRecordBatchStream, common_error::ext::BoxedError> {
        let is_reading_physical_region = self.is_physical_region(region_id);

        if is_reading_physical_region {
            self.mito
                .scan_to_stream(region_id, request)
                .await
                .map_err(common_error::ext::BoxedError::new)
        } else {
            let physical_region_id = self
                .get_physical_region_id(region_id)
                .await
                .map_err(common_error::ext::BoxedError::new)?;
            let request = self
                .transform_request(physical_region_id, region_id, request)
                .await
                .map_err(common_error::ext::BoxedError::new)?;
            self.mito
                .scan_to_stream(physical_region_id, request)
                .await
                .map_err(common_error::ext::BoxedError::new)
        }
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashSet;
    use std::fmt;
    use std::time::Duration;

    use api::v1::value::ValueData;
    use api::v1::{ColumnSchema, Row, Rows, Value};
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use datafusion::physical_plan::DisplayFormatType;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datatypes::series::samples::SampleRef;
    use futures_util::TryStreamExt;
    use futures_util::future::try_join_all;
    use mito_codec::row_converter::{SparseOffsetsCache, SparsePrimaryKeyCodec};
    use mito2::config::MitoConfig;
    use store_api::region_engine::{BoundTag, RawLabelSource};
    use store_api::region_engine::{PrepareRequest, QueryScanContext};
    use store_api::region_request::{RegionFlushRequest, RegionPutRequest, RegionRequest};
    use store_api::storage::{TimeSeriesDistribution, TimeSeriesRowSelector};

    use super::*;
    use crate::config::EngineConfig;
    use crate::test_util::{
        self, TestEnv, alter_logical_region_add_tag_columns, build_rows,
        create_logical_region_request, row_schema_with_tags,
    };

    struct ScannerDisplay<'a>(&'a dyn store_api::region_engine::RegionScanner);

    impl fmt::Display for ScannerDisplay<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.0.fmt_as(DisplayFormatType::Default, f)
        }
    }

    async fn count_scanner_rows(scanner: &mut RegionScannerRef, partitions: usize) -> usize {
        let ranges = scanner
            .properties()
            .partitions
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let mut prepared = vec![Vec::new(); partitions];
        prepared[0] = ranges;
        scanner
            .prepare(
                PrepareRequest::default()
                    .with_ranges(prepared)
                    .with_target_partitions(partitions),
            )
            .unwrap();

        let metrics = ExecutionPlanMetricsSet::default();
        let context = QueryScanContext::default();
        let streams = (0..partitions)
            .map(|partition| {
                scanner
                    .scan_partition(&context, &metrics, partition)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        try_join_all(streams.into_iter().map(|stream| async move {
            stream
                .try_fold(0, |rows, batch| async move { Ok(rows + batch.num_rows()) })
                .await
        }))
        .await
        .unwrap()
        .into_iter()
        .sum()
    }

    #[tokio::test]
    async fn test_sketch_reads_forward_only_physical_regions() {
        use common_base::Plugins;
        use common_time::Timestamp;
        use mito2::sst::index::sketch_reader::{
            SketchReadContext, SketchReadHandler, SketchReadHandlerRef,
        };
        use store_api::sketch::{ColumnSketchQuery, SketchQuery, SketchTimeRange};

        #[derive(Debug)]
        struct Handler;

        #[async_trait::async_trait]
        impl SketchReadHandler for Handler {
            async fn query(
                &self,
                context: SketchReadContext<'_>,
                _request: &SketchRequest,
            ) -> std::result::Result<SketchResponse, BoxedError> {
                assert_eq!(
                    context.snapshot.metadata().region_id,
                    utils::to_data_region_id(RegionId::new(1, 2))
                );
                Ok(SketchResponse {
                    groups: vec![],
                    results: vec![],
                    sampling_info: context.sampling,
                })
            }
        }

        let mut mito_env = mito2::test_util::TestEnv::new().await;
        let plugins = Plugins::new();
        plugins.insert::<SketchReadHandlerRef>(Arc::new(Handler));
        let mito = mito_env
            .create_engine_with_plugins(MitoConfig::default(), plugins)
            .await;
        let env = TestEnv::with_mito_engine(mito_env, mito);
        env.init_metric_region().await;
        let request = SketchRequest {
            time_range: SketchTimeRange {
                start: Timestamp::new_millisecond(0),
                end: Timestamp::new_millisecond(1),
            },
            items: vec![ColumnSketchQuery {
                column_name: DATA_SCHEMA_TABLE_ID_COLUMN_NAME.into(),
                op: SketchQuery::DistinctCount,
            }],
            sampling: None,
        };
        let engine = env.metric();
        let reader = RegionEngine::sketch_reader(&engine).unwrap();
        reader
            .query(env.default_physical_region_id(), request.clone())
            .await
            .unwrap();
        assert_eq!(
            reader
                .query(env.default_logical_region_id(), request)
                .await
                .unwrap_err()
                .status_code(),
            StatusCode::Unsupported
        );
    }

    #[tokio::test]
    async fn test_invalid_logical_projection() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;

        let logical_region_id = env.default_logical_region_id();
        let invalid_index = usize::MAX;
        let request = ScanRequest {
            projection: Some(vec![invalid_index]),
            ..Default::default()
        };

        let error =
            match RegionEngine::handle_query(&env.metric(), logical_region_id, request).await {
                Ok(_) => panic!("invalid logical projection unexpectedly succeeded"),
                Err(error) => error,
            };

        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
        assert!(
            error.to_string().contains(&format!(
                "projection index {invalid_index} is out of bounds"
            )),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn test_single_logical_region_scan_properties() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;

        let physical_region_id = env.default_physical_region_id();
        let logical_region_id = env.default_logical_region_id();
        let table_id = logical_expr::col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let table_filter = table_id
            .clone()
            .eq(logical_expr::lit(logical_region_id.table_id()));
        let job_filter = logical_expr::col("job").eq(logical_expr::lit("api"));
        for (filters, logical_region) in [
            (vec![], false),
            (vec![table_filter.clone()], true),
            (
                vec![logical_expr::lit(logical_region_id.table_id()).eq(table_id.clone())],
                true,
            ),
            (vec![job_filter.clone(), table_filter.clone()], true),
            (vec![job_filter.clone().and(table_filter.clone())], true),
            (
                vec![
                    table_filter.clone().and(
                        job_filter
                            .clone()
                            .or(logical_expr::col("job").eq(logical_expr::lit("db"))),
                    ),
                ],
                true,
            ),
            (
                vec![
                    table_filter
                        .clone()
                        .or(table_id.clone().eq(logical_expr::lit(4u32))),
                ],
                false,
            ),
            (vec![table_filter.clone().or(job_filter.clone())], false),
            (
                vec![table_id.clone().not_eq(logical_expr::lit(4u32))],
                false,
            ),
            (vec![table_id.clone().gt(logical_expr::lit(4u32))], false),
            (
                vec![table_id.eq(logical_expr::lit(ScalarValue::UInt32(None)))],
                false,
            ),
            (vec![job_filter], false),
        ] {
            let scanner = env
                .metric()
                .handle_query(
                    physical_region_id,
                    ScanRequest {
                        filters: filters.clone(),
                        distribution: Some(TimeSeriesDistribution::PerSeries),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                scanner.properties().is_logical_region(),
                logical_region,
                "{filters:?}"
            );
        }

        let scanner = env
            .metric()
            .handle_query(logical_region_id, ScanRequest::default())
            .await
            .unwrap();
        assert!(scanner.properties().is_logical_region());

        // A table-ID filter alone cannot grant metric guarantees to a Mito scan.
        let scanner = env
            .mito()
            .handle_query(
                utils::to_data_region_id(physical_region_id),
                ScanRequest {
                    filters: vec![table_filter],
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(!scanner.properties().is_logical_region());
    }

    #[tokio::test]
    async fn test_transform_scan_req() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;

        let logical_region_id = env.default_logical_region_id();
        let physical_region_id = env.default_physical_region_id();

        // create another logical region
        let logical_region_id2 = RegionId::new(1112345678, 999);
        let create_request =
            create_logical_region_request(&["123", "456", "789"], physical_region_id, "blabla");
        env.metric()
            .handle_request(logical_region_id2, RegionRequest::Create(create_request))
            .await
            .unwrap();

        // add columns to the first logical region
        let alter_request =
            alter_logical_region_add_tag_columns(123456, &["987", "798", "654", "321"]);
        env.metric()
            .handle_request(logical_region_id, RegionRequest::Alter(alter_request))
            .await
            .unwrap();

        // check explicit projection
        let projection = Some(vec![0, 1, 2, 3, 4, 5, 6]);
        let tag_scan = Some(MetadataTagScan::Logical(logical_region_id.table_id()));
        let scan_req = ScanRequest {
            projection,
            filters: vec![],
            series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
            metadata_tag_scan: tag_scan.clone(),
            ..Default::default()
        };

        let scan_req = env
            .metric()
            .inner
            .transform_request(physical_region_id, logical_region_id, scan_req)
            .await
            .unwrap();

        assert_eq!(
            scan_req.projection.as_deref().unwrap(),
            &[11, 10, 9, 8, 0, 1, 4]
        );
        assert_eq!(scan_req.filters.len(), 1);
        assert_eq!(
            scan_req.series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
        assert_eq!(scan_req.metadata_tag_scan, tag_scan);
        assert_eq!(
            scan_req.filters[0],
            logical_expr::col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                .eq(logical_expr::lit(logical_region_id.table_id()))
        );

        // check default projection
        let scan_req = ScanRequest {
            metadata_tag_scan: Some(MetadataTagScan::Physical),
            ..Default::default()
        };
        let scan_req = env
            .metric()
            .inner
            .transform_request(physical_region_id, logical_region_id, scan_req)
            .await
            .unwrap();
        assert_eq!(
            scan_req.projection.as_deref().unwrap(),
            &[11, 10, 9, 8, 0, 1, 4]
        );
        assert_eq!(
            scan_req.metadata_tag_scan,
            Some(MetadataTagScan::Logical(logical_region_id.table_id()))
        );
    }

    #[tokio::test]
    async fn test_series_scan_reads_metric_region() {
        let env = TestEnv::with_mito_config(
            "test_series_scan",
            MitoConfig::default(),
            EngineConfig::default(),
        )
        .await;
        env.init_metric_region().await;

        let physical_region_id = env.default_physical_region_id();
        let logical_region_id = env.default_logical_region_id();
        let logical_region_id_2 = RegionId::new(1024, logical_region_id.region_number());
        env.metric()
            .handle_request(
                logical_region_id_2,
                RegionRequest::Create(create_logical_region_request(
                    &["job"],
                    physical_region_id,
                    "test_metric_region_2",
                )),
            )
            .await
            .unwrap();

        let schema = test_util::row_schema_with_tags(&["job"]);
        let put = |rows| {
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: Rows {
                    schema: schema.clone(),
                    rows: test_util::build_rows(1, rows),
                },
                hint: None,
                partition_expr_version: None,
            })
        };
        env.metric()
            .handle_request(logical_region_id, put(3))
            .await
            .unwrap();
        env.metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
        env.metric()
            .handle_request(logical_region_id, put(2))
            .await
            .unwrap();
        env.metric()
            .handle_request(logical_region_id_2, put(4))
            .await
            .unwrap();

        let data_region_id = utils::to_data_region_id(physical_region_id);
        let request = ScanRequest {
            distribution: Some(TimeSeriesDistribution::PerSeries),
            ..Default::default()
        };
        let mut scanner = env
            .mito()
            .handle_query(data_region_id, request)
            .await
            .unwrap();

        let rows = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            count_scanner_rows(&mut scanner, 2),
        )
        .await
        .expect("series scan should complete");
        assert_eq!(7, rows);

        let explain = ScannerDisplay(scanner.as_ref()).to_string();
        assert!(explain.contains("\"mode\":\"legacy\""), "{explain}");
    }

    async fn narthex_test_env() -> TestEnv {
        let env = TestEnv::new().await;
        env.create_narthex_physical_region(
            env.default_physical_region_id(),
            &TestEnv::default_table_dir(),
            vec![
                ("sst_format".to_string(), "narthex".to_string()),
                (
                    "memtable.bulk.encode_row_threshold".to_string(),
                    "1000".to_string(),
                ),
                (
                    "memtable.bulk.encode_bytes_threshold".to_string(),
                    "1000000".to_string(),
                ),
            ],
        )
        .await;
        env
    }

    async fn put_job_row(env: &TestEnv, logical_region_id: RegionId, job: &str, ts: i64) {
        env.metric()
            .handle_request(
                logical_region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows: vec![Row {
                            values: vec![
                                Value {
                                    value_data: Some(ValueData::TimestampMillisecondValue(ts)),
                                },
                                Value {
                                    value_data: Some(ValueData::F64Value(ts as f64)),
                                },
                                Value {
                                    value_data: Some(ValueData::StringValue(job.to_string())),
                                },
                            ],
                        }],
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();
    }

    async fn collect_metadata_tag_batches(
        env: &TestEnv,
        region_id: RegionId,
        request: ScanRequest,
    ) -> std::result::Result<Vec<common_recordbatch::RecordBatch>, BoxedError> {
        let mut scanner = env.metric().handle_query(region_id, request).await?;
        let ranges = scanner
            .properties()
            .partitions
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let prepared = if ranges.len() >= 2 {
            let mid = ranges.len() / 2;
            vec![ranges[..mid].to_vec(), ranges[mid..].to_vec()]
        } else {
            vec![ranges]
        };
        let partitions = prepared.len();
        scanner.prepare(
            PrepareRequest::default()
                .with_ranges(prepared)
                .with_target_partitions(partitions),
        )?;
        let metrics = ExecutionPlanMetricsSet::default();
        let context = QueryScanContext::default();
        let mut batches = Vec::new();
        for partition in 0..partitions {
            let stream = scanner.scan_partition(&context, &metrics, partition)?;
            batches.extend(
                stream
                    .try_collect::<Vec<_>>()
                    .await
                    .map_err(BoxedError::new)?,
            );
        }
        Ok(batches)
    }

    fn string_tag_values(batch: &common_recordbatch::RecordBatch, name: &str) -> Vec<String> {
        use datatypes::arrow::array::StringArray;
        use datatypes::arrow::compute::cast;
        use datatypes::arrow::datatypes::DataType;

        let array = batch.column_by_name(name).unwrap();
        let array = cast(array.as_ref(), &DataType::Utf8).unwrap();
        array
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .map(|value| value.unwrap().to_string())
            .collect()
    }

    fn u32_values(batch: &common_recordbatch::RecordBatch, name: &str) -> Vec<u32> {
        use datatypes::arrow::array::UInt32Array;

        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    #[tokio::test]
    async fn test_narthex_logical_metadata_tag_scan_reads_live_series_tags() {
        use datafusion::logical_expr::{col, lit};
        use datatypes::arrow::datatypes::DataType;

        let env = narthex_test_env().await;
        let physical_region_id = env.default_physical_region_id();
        let logical_a = env.default_logical_region_id();
        let logical_b = RegionId::new(1024, logical_a.region_number());
        for logical in [logical_a, logical_b] {
            env.metric()
                .handle_request(
                    logical,
                    RegionRequest::Create(create_logical_region_request(
                        &["job"],
                        physical_region_id,
                        &format!("logical/{}", logical.table_id()),
                    )),
                )
                .await
                .unwrap();
        }
        for (logical, job) in [(logical_a, "a"), (logical_b, "b")] {
            put_job_row(&env, logical, job, 0).await;
        }
        let logical_metadata = env
            .metric()
            .inner
            .logical_region_metadata(physical_region_id, logical_a)
            .await
            .unwrap();
        let job_index = logical_metadata.column_index_by_name("job").unwrap();

        // Unflushed memtable keys answer the logical metadata read before any flush.
        let batches = collect_metadata_tag_batches(
            &env,
            logical_a,
            ScanRequest {
                projection: Some(vec![job_index]),
                metadata_tag_scan: Some(MetadataTagScan::Physical),
                preserve_pk_dictionary_encoding: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let schema = batches[0].df_record_batch().schema();
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["job"]
        );
        assert_eq!(
            schema.field_with_name("job").unwrap().data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
        );
        let mut jobs = batches
            .iter()
            .flat_map(|batch| string_tag_values(batch, "job"))
            .collect::<Vec<_>>();
        jobs.sort();
        assert_eq!(jobs, vec!["a".to_string()]);

        env.metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
        for (logical, job, ts) in [(logical_a, "c", 1), (logical_b, "d", 1)] {
            put_job_row(&env, logical, job, ts).await;
        }

        // The flushed index and unflushed memtable keys answer together, split
        // across two nonempty prepared partitions and read once each.
        let batches = collect_metadata_tag_batches(
            &env,
            logical_a,
            ScanRequest {
                projection: Some(vec![job_index]),
                metadata_tag_scan: Some(MetadataTagScan::Physical),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            batches[0]
                .df_record_batch()
                .schema()
                .field_with_name("job")
                .unwrap()
                .data_type(),
            &DataType::Utf8
        );
        let mut jobs = batches
            .iter()
            .flat_map(|batch| string_tag_values(batch, "job"))
            .collect::<Vec<_>>();
        jobs.sort();
        assert_eq!(jobs, vec!["a".to_string(), "c".to_string()]);

        let batches = collect_metadata_tag_batches(
            &env,
            logical_a,
            ScanRequest {
                projection: Some(vec![job_index]),
                filters: vec![col("job").eq(lit("c"))],
                metadata_tag_scan: Some(MetadataTagScan::Physical),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let jobs = batches
            .iter()
            .flat_map(|batch| string_tag_values(batch, "job"))
            .collect::<Vec<_>>();
        assert_eq!(jobs, vec!["c".to_string()]);

        // Zero tag projection enumerates distinct series without output columns.
        let batches = collect_metadata_tag_batches(
            &env,
            logical_a,
            ScanRequest {
                projection: Some(vec![]),
                metadata_tag_scan: Some(MetadataTagScan::Physical),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(batches.iter().all(|batch| batch.num_columns() == 0));
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            2
        );

        let error = collect_metadata_tag_batches(
            &env,
            logical_a,
            ScanRequest {
                projection: Some(vec![job_index]),
                metadata_tag_scan: Some(MetadataTagScan::Logical(logical_a.table_id() + 1)),
                ..Default::default()
            },
        )
        .await
        .expect_err("a mismatched logical table id must not fall back to sample rows");
        assert!(
            matches!(
                error.status_code(),
                StatusCode::InvalidArguments | StatusCode::Unsupported
            ),
            "unexpected metadata tag scan refusal: {error}"
        );

        let duplicate_projection = collect_metadata_tag_batches(
            &env,
            logical_a,
            ScanRequest {
                projection: Some(vec![job_index, job_index]),
                metadata_tag_scan: Some(MetadataTagScan::Physical),
                ..Default::default()
            },
        )
        .await;
        assert!(
            matches!(
                &duplicate_projection,
                Err(error) if error.status_code() == StatusCode::InvalidArguments
            ),
            "a duplicate metadata tag projection must return InvalidArguments"
        );
    }

    #[tokio::test]
    async fn test_narthex_physical_metadata_tag_scan_reads_live_series_tags() {
        use datafusion::logical_expr::{col, lit};
        use datatypes::arrow::datatypes::DataType;

        let env = narthex_test_env().await;
        let physical_region_id = env.default_physical_region_id();
        let logical_a = env.default_logical_region_id();
        let logical_b = RegionId::new(1024, logical_a.region_number());
        for logical in [logical_a, logical_b] {
            env.metric()
                .handle_request(
                    logical,
                    RegionRequest::Create(create_logical_region_request(
                        &["job"],
                        physical_region_id,
                        &format!("logical/{}", logical.table_id()),
                    )),
                )
                .await
                .unwrap();
        }
        for (logical, job, ts) in [(logical_a, "a", 0), (logical_b, "b", 0)] {
            put_job_row(&env, logical, job, ts).await;
        }
        env.metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let physical_metadata = env
            .metric()
            .inner
            .load_region_metadata(physical_region_id)
            .await
            .unwrap();
        let table_id_index = physical_metadata
            .column_index_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
            .unwrap();
        let job_index = physical_metadata.column_index_by_name("job").unwrap();
        let table_id_column = col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let table_a = logical_a.table_id();
        let table_b = logical_b.table_id();

        // An exact `__table_id == id` filter satisfies a physical metadata tag scan.
        let batches = collect_metadata_tag_batches(
            &env,
            physical_region_id,
            ScanRequest {
                projection: Some(vec![table_id_index, job_index]),
                filters: vec![table_id_column.clone().eq(lit(table_a))],
                metadata_tag_scan: Some(MetadataTagScan::Physical),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut rows = batches
            .iter()
            .flat_map(|batch| {
                u32_values(batch, DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                    .into_iter()
                    .zip(string_tag_values(batch, "job"))
            })
            .collect::<Vec<_>>();
        rows.sort();
        assert_eq!(rows, vec![(table_a, "a".to_string())]);

        // An `IN` restriction selects multiple table ids.
        let batches = collect_metadata_tag_batches(
            &env,
            physical_region_id,
            ScanRequest {
                projection: Some(vec![table_id_index, job_index]),
                filters: vec![
                    table_id_column
                        .clone()
                        .in_list(vec![lit(table_a), lit(table_b)], false),
                ],
                metadata_tag_scan: Some(MetadataTagScan::Physical),
                preserve_pk_dictionary_encoding: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let schema = batches[0].df_record_batch().schema();
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME, "job"]
        );
        assert_eq!(
            schema.field_with_name("job").unwrap().data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
        );
        let mut rows = batches
            .iter()
            .flat_map(|batch| {
                u32_values(batch, DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                    .into_iter()
                    .zip(string_tag_values(batch, "job"))
            })
            .collect::<Vec<_>>();
        rows.sort();
        assert_eq!(
            rows,
            vec![(table_a, "a".to_string()), (table_b, "b".to_string())]
        );

        let error = collect_metadata_tag_batches(
            &env,
            physical_region_id,
            ScanRequest {
                projection: Some(vec![table_id_index, job_index]),
                filters: vec![col("job").eq(lit("a"))],
                metadata_tag_scan: Some(MetadataTagScan::Physical),
                ..Default::default()
            },
        )
        .await
        .expect_err("a physical metadata tag scan without a table id restriction must be refused");
        assert!(
            matches!(
                error.status_code(),
                StatusCode::InvalidArguments | StatusCode::Unsupported
            ),
            "unexpected metadata tag scan refusal: {error}"
        );
    }

    /// Writes the same rows to every logical region in four flushes, then
    /// compacts the data region so its output certifies logical row counts.
    async fn logical_count_env(prefix: &str, logical_regions: &[RegionId]) -> TestEnv {
        let env = TestEnv::with_mito_config(
            prefix,
            MitoConfig {
                experimental_metadata_aggr: true,
                min_compaction_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            },
            EngineConfig::default(),
        )
        .await;
        let physical_region_id = env.default_physical_region_id();
        env.create_physical_region(
            physical_region_id,
            &TestEnv::default_table_dir(),
            vec![
                ("compaction.type".to_string(), "twcs".to_string()),
                (
                    "compaction.twcs.trigger_file_num".to_string(),
                    "2".to_string(),
                ),
            ],
        )
        .await;
        for region_id in logical_regions {
            env.create_logical_region(physical_region_id, *region_id)
                .await;
        }
        for _ in 0..4 {
            for region_id in logical_regions {
                let request = RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows: build_rows(1, 10),
                    },
                    hint: None,
                    partition_expr_version: None,
                });
                env.metric()
                    .handle_request(*region_id, request)
                    .await
                    .unwrap();
            }
            env.metric()
                .handle_request(
                    physical_region_id,
                    RegionRequest::Flush(RegionFlushRequest::default()),
                )
                .await
                .unwrap();
        }
        let data_region_id = utils::to_data_region_id(physical_region_id);
        env.mito()
            .handle_request(data_region_id, RegionRequest::Compact(Default::default()))
            .await
            .unwrap();
        let region = env.mito().find_region(data_region_id).unwrap();
        let expected_rows = (10 * logical_regions.len()) as u64;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (files, _) = region.all_manifest_files().await;
                if files.len() == 1
                    && files[0].dedup_marker_trusted
                    && files[0].num_rows == expected_rows
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("compaction did not settle to one marker-trusted SST of {expected_rows} rows")
        });
        env
    }

    async fn logical_exact_count(env: &TestEnv, region_id: RegionId) -> Option<usize> {
        env.metric()
            .handle_query(
                region_id,
                ScanRequest {
                    metadata_aggr_hint: Some(store_api::storage::MetadataAggrHint::row_count()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .properties()
            .exact_num_rows()
    }

    #[tokio::test]
    async fn test_metadata_aggr_absorbs_logical_table_id_filter() {
        let logical = RegionId::new(3, 2);
        let env = logical_count_env("test_metadata_aggr_logical", &[logical]).await;
        assert_eq!(logical_exact_count(&env, logical).await, Some(10));

        // Shared files span both table ids, so the added filter is not redundant.
        let env =
            logical_count_env("test_metadata_aggr_shared", &[logical, RegionId::new(4, 2)]).await;
        assert_eq!(logical_exact_count(&env, logical).await, None);
    }

    #[tokio::test]
    async fn test_metadata_aggr_split_keeps_logical_scan_properties() {
        let logical = RegionId::new(3, 2);
        let env = logical_count_env("test_metadata_aggr_split", &[logical]).await;
        // Newer rows stay in the memtable, in a partition two days after the
        // compacted file, so that file is exact.
        let mut rows = build_rows(1, 5);
        for row in &mut rows {
            let Some(ValueData::TimestampMillisecondValue(ts)) = row.values[0].value_data else {
                unreachable!()
            };
            row.values[0].value_data =
                Some(ValueData::TimestampMillisecondValue(ts + 2 * 86_400_000));
        }
        env.metric()
            .handle_request(
                logical,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows,
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();

        let mut scanner = env
            .metric()
            .handle_query(
                logical,
                ScanRequest {
                    metadata_aggr_hint: Some(store_api::storage::MetadataAggrHint::row_count()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(scanner.properties().exact_num_rows(), None);
        let split = scanner.take_statistics_split().unwrap();
        assert_eq!(split.exact_rows(), Some(10));
        let data_region_id = utils::to_data_region_id(env.default_physical_region_id());
        assert!(split.residual.properties().is_logical_region());
        assert_eq!(
            split.residual.properties().query_load_region_id(),
            Some(data_region_id)
        );
    }

    #[tokio::test]
    async fn test_metadata_aggr_logical_time_extrema_isolates_tables() {
        use store_api::region_engine::ExactValueStat;
        use store_api::storage::{ColumnStatFlags, MetadataAggrHint};

        let env = TestEnv::with_mito_config(
            "test_metadata_aggr_logical_extrema",
            MitoConfig {
                experimental_metadata_aggr: true,
                min_compaction_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            },
            EngineConfig::default(),
        )
        .await;
        let physical_region_id = env.default_physical_region_id();
        env.create_physical_region(physical_region_id, &TestEnv::default_table_dir(), vec![])
            .await;
        let logical_a = RegionId::new(3, 2);
        let logical_b = RegionId::new(4, 2);
        for id in [logical_a, logical_b] {
            env.create_logical_region(physical_region_id, id).await;
        }

        let put_with_offset = |base_ms: i64, count: usize| {
            let mut rows = build_rows(1, count);
            for (idx, row) in rows.iter_mut().enumerate() {
                row.values[0].value_data = Some(ValueData::TimestampMillisecondValue(
                    base_ms + idx as i64 * 1_000,
                ));
            }
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: Rows {
                    schema: row_schema_with_tags(&["job"]),
                    rows,
                },
                hint: None,
                partition_expr_version: None,
            })
        };

        // Flush logical_a ([10_000..=12_000]) and logical_b ([1_000..=25_000])
        // into separate SSTs first: each file belongs to one logical table.
        env.metric()
            .handle_request(logical_a, put_with_offset(10_000, 3))
            .await
            .unwrap();
        env.metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let mut b_rows = build_rows(1, 2);
        b_rows[0].values[0].value_data = Some(ValueData::TimestampMillisecondValue(1_000));
        b_rows[1].values[0].value_data = Some(ValueData::TimestampMillisecondValue(25_000));
        env.metric()
            .handle_request(
                logical_b,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows: b_rows,
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();
        env.metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let ts_id = env
            .metric()
            .get_metadata(logical_a)
            .await
            .unwrap()
            .time_index_column()
            .column_id;
        let hint = MetadataAggrHint::row_count()
            .with_column(ts_id, ColumnStatFlags::min().union(ColumnStatFlags::max()));
        let mut scanner = env
            .metric()
            .handle_query(
                logical_a,
                ScanRequest {
                    metadata_aggr_hint: Some(hint.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // logical_a's SST is answered from metadata (`[10_000..=12_000]`),
        // while logical_b's disjoint SST stays residual without leaking `[1_000..=25_000]`.
        let split = scanner.take_statistics_split().unwrap();
        assert_eq!(split.stats.exact_rows, Some(3));
        assert_eq!(
            split.stats.columns[&ts_id].min_value,
            ExactValueStat::Value(ScalarValue::TimestampMillisecond(Some(10_000), None))
        );
        assert_eq!(
            split.stats.columns[&ts_id].max_value,
            ExactValueStat::Value(ScalarValue::TimestampMillisecond(Some(12_000), None))
        );

        // Now flush both tables together into one shared SST: neither logical
        // table owns the shared file, so no shared SST bounds may be claimed.
        env.metric()
            .handle_request(logical_a, put_with_offset(30_000, 1))
            .await
            .unwrap();
        env.metric()
            .handle_request(logical_b, put_with_offset(500, 1))
            .await
            .unwrap();
        env.metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
        let data_region_id = utils::to_data_region_id(physical_region_id);
        env.mito()
            .handle_request(data_region_id, RegionRequest::Compact(Default::default()))
            .await
            .unwrap();
        let region = env.mito().find_region(data_region_id).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (files, _) = region.all_manifest_files().await;
                if files.len() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let mut shared_scanner = env
            .metric()
            .handle_query(
                logical_a,
                ScanRequest {
                    metadata_aggr_hint: Some(hint),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(shared_scanner.properties().metadata_aggr_stats().is_none());
        assert!(shared_scanner.take_statistics_split().is_none());
    }

    #[tokio::test]
    async fn test_raw_series_scan_uses_logical_metric_route_and_bound_metadata() {
        let env = TestEnv::with_mito_config(
            "test_logical_raw_series_scan",
            MitoConfig::default(),
            EngineConfig::default(),
        )
        .await;
        env.init_metric_region().await;

        let physical_region_id = env.default_physical_region_id();
        let logical_a = env.default_logical_region_id();
        let logical_b = RegionId::new(1024, logical_a.region_number());
        let mut create_b = create_logical_region_request(
            &["job", "private"],
            physical_region_id,
            "test_logical_raw_series_scan_b",
        );
        // Deliberately request ids different from A's assigned physical ids.
        for (index, column) in create_b.column_metadatas.iter_mut().enumerate().skip(2) {
            column.column_id = 100 + index as u32;
        }
        env.metric()
            .handle_request(logical_b, RegionRequest::Create(create_b))
            .await
            .unwrap();

        let write = |schema: Vec<ColumnSchema>, tag_values: &[&[&str]], start: i64| {
            let rows = tag_values
                .iter()
                .enumerate()
                .map(|(offset, tags)| {
                    let mut values = vec![
                        Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(
                                start + offset as i64,
                            )),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value((start + offset as i64) as f64)),
                        },
                    ];
                    values.extend(tags.iter().map(|tag| Value {
                        value_data: Some(ValueData::StringValue((*tag).to_string())),
                    }));
                    Row { values }
                })
                .collect();
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: Rows { schema, rows },
                hint: None,
                partition_expr_version: None,
            })
        };
        env.metric()
            .handle_request(
                logical_a,
                write(
                    test_util::row_schema_with_tags(&["job"]),
                    &[&["a-one"], &["a-two"]],
                    10,
                ),
            )
            .await
            .unwrap();
        env.metric()
            .handle_request(
                logical_b,
                write(
                    test_util::row_schema_with_tags(&["job", "private"]),
                    &[&["b-one", "private-one"], &["b-two", "private-two"]],
                    100,
                ),
            )
            .await
            .unwrap();
        env.metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let logical_metadata = env
            .metric()
            .inner
            .logical_region_metadata(physical_region_id, logical_a)
            .await
            .unwrap();
        let metric = env.metric();
        let mut scanner = metric
            .handle_query(
                logical_a,
                ScanRequest {
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    projection: Some(vec![0, 1]), // job is bound although not projected.
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let physical_metadata = scanner.metadata();
        assert_eq!(logical_metadata.region_id, logical_a);
        assert_eq!(
            scanner
                .schema()
                .column_schemas()
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["greptime_timestamp", "greptime_value"]
        );

        let logical_tags = logical_metadata
            .column_metadatas
            .iter()
            .filter(|column| column.semantic_type == SemanticType::Tag)
            .map(|column| {
                let physical = physical_metadata
                    .column_by_name(&column.column_schema.name)
                    .expect("logical tag must exist in scan metadata");
                assert_eq!(physical.semantic_type, SemanticType::Tag);
                assert_eq!(
                    physical.column_schema.data_type,
                    column.column_schema.data_type
                );
                BoundTag {
                    column_id: physical.column_id,
                    name: Arc::from(column.column_schema.name.as_str()),
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(logical_tags.len(), 1);
        assert_eq!(logical_tags[0].name.as_ref(), "job");
        assert!(
            !logical_tags
                .iter()
                .any(|tag| tag.name.as_ref() == "private")
        );
        let assigned_job_id = physical_metadata.column_by_name("job").unwrap().column_id;
        assert_ne!(assigned_job_id, 102);
        let logical_tags: Arc<[BoundTag]> = logical_tags.into();
        let source = RawLabelSource::PrimaryKey {
            metric_name: Arc::from("fixture_metric"),
            physical_metadata: physical_metadata.clone(),
            logical_tags: logical_tags.clone(),
        };

        // The acquired scanner and source retain their immutable schema snapshot across an alter.
        env.metric()
            .handle_request(
                logical_b,
                RegionRequest::Alter(alter_logical_region_add_tag_columns(
                    200,
                    &["later_private"],
                )),
            )
            .await
            .unwrap();
        let fresh_scanner = metric
            .handle_query(
                logical_a,
                ScanRequest {
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    projection: Some(vec![0, 1]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let fresh_metadata = fresh_scanner.metadata();
        assert!(!Arc::ptr_eq(&physical_metadata, &fresh_metadata));
        assert!(fresh_metadata.schema_version > physical_metadata.schema_version);
        assert!(fresh_metadata.column_by_name("later_private").is_some());
        assert!(physical_metadata.column_by_name("later_private").is_none());
        assert!(Arc::ptr_eq(
            match &source {
                RawLabelSource::PrimaryKey {
                    physical_metadata, ..
                } => physical_metadata,
                RawLabelSource::Explicit => unreachable!(),
            },
            &scanner.metadata()
        ));
        let mismatched_source = RawLabelSource::PrimaryKey {
            metric_name: Arc::from("fixture_metric"),
            physical_metadata: fresh_metadata,
            logical_tags: logical_tags.clone(),
        };
        assert!(
            scanner
                .scan_series_partition(
                    &QueryScanContext::default(),
                    &ExecutionPlanMetricsSet::default(),
                    0,
                    &mismatched_source
                )
                .is_err()
        );
        drop(fresh_scanner);

        let ranges = scanner
            .properties()
            .partitions
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let partitions = scanner.properties().partitions.len().max(1);
        let mut prepared_ranges = vec![Vec::new(); partitions];
        prepared_ranges[0] = ranges;
        scanner
            .prepare(
                PrepareRequest::default()
                    .with_ranges(prepared_ranges)
                    .with_target_partitions(partitions),
            )
            .unwrap();
        let scan_context = QueryScanContext::default();
        let scan_metrics = ExecutionPlanMetricsSet::default();
        let mut samples = Vec::new();
        let mut keys = HashSet::new();
        let mut decoded_jobs = HashSet::new();
        let mut last_markers = 0;
        for partition in 0..partitions {
            let stream = scanner
                .scan_series_partition(&scan_context, &scan_metrics, partition, &source)
                .unwrap()
                .expect("metric scanner should support raw series");
            assert_eq!(
                stream
                    .schema()
                    .fields
                    .iter()
                    .map(|field| field.name.as_ref())
                    .collect::<Vec<_>>(),
                vec!["greptime_value"]
            );
            match stream.label_source() {
                RawLabelSource::PrimaryKey {
                    metric_name,
                    physical_metadata: bound_metadata,
                    logical_tags: bound_tags,
                } => {
                    assert_eq!(metric_name.as_ref(), "fixture_metric");
                    assert!(Arc::ptr_eq(bound_metadata, &physical_metadata));
                    assert_eq!(bound_tags.len(), 1);
                    assert_eq!(bound_tags[0].name.as_ref(), "job");
                    assert_eq!(bound_tags[0].column_id, assigned_job_id);
                }
                RawLabelSource::Explicit => panic!("expected scan-bound primary-key source"),
            }
            let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
            for chunk in chunks {
                assert!(chunk.metric.is_none());
                assert!(!chunk.identity.primary_key().unwrap().is_empty());
                let key_bytes = chunk.identity.primary_key().unwrap().as_slice();
                let key_codec = SparsePrimaryKeyCodec::new(&physical_metadata);
                let (table_id, _) = key_codec.decode_ids(key_bytes).unwrap();
                assert_eq!(table_id, logical_a.table_id());
                let mut offsets = SparseOffsetsCache::default();
                let job_offset = key_codec.has_column(key_bytes, &mut offsets, assigned_job_id);
                assert!(
                    job_offset.is_some(),
                    "complete identity must include job tag"
                );
                let job_value = key_codec
                    .decode_value_at(key_bytes, job_offset.unwrap(), assigned_job_id)
                    .unwrap();
                decoded_jobs.insert(job_value.to_string());
                keys.insert(key_bytes.to_vec());
                last_markers += usize::from(chunk.is_last);
                let times = chunk.time.as_buffer().as_ref();
                samples.extend(times.iter().enumerate().map(|(index, time)| {
                    let value = match chunk.fields.get(0).unwrap().sample(index) {
                        SampleRef::Float(value) => value,
                        _ => panic!("expected a float sample"),
                    };
                    (*time, value)
                }));
            }
        }
        samples.sort_by_key(|left| left.0);
        assert_eq!(samples, vec![(10, 10.0), (11, 11.0)]);
        assert_eq!(keys.len(), 2);
        assert_eq!(
            decoded_jobs,
            ["a-one".to_string(), "a-two".to_string()].into()
        );
        assert_eq!(last_markers, 2);
    }
}
