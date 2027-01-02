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

//! All query handler traits for various request protocols, like SQL or GRPC.
//!
//! Instance that wishes to support certain request protocol, just implement the corresponding
//! trait, the Server will handle codec for you.
//!
//! Note:
//! Query handlers are not confined to only handle read requests, they are expecting to handle
//! write requests too. So the "query" here not might seem ambiguity. However, "query" has been
//! used as some kind of "convention", it's the "Q" in "SQL". So we might better stick to the
//! word "query".

pub mod grpc;
pub mod sql;

use std::collections::HashMap;
use std::sync::Arc;

use api::prom_store::remote::ReadRequest;
use api::v1::RowInsertRequests;
use async_trait::async_trait;
use catalog::CatalogManager;
use common_query::Output;
use datatypes::timestamp::TimestampNanosecond;
use headers::HeaderValue;
use log_query::LogQuery;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use operator::insert::PreparedMetricInserts;
use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
use pipeline::{
    GreptimePipelineParams, Pipeline, PipelineInfo, PipelineOptions, PipelineVersion, PipelineWay,
};
use serde_json::Value;
use session::context::{QueryContext, QueryContextRef};
use table::metadata::TableInfoRef;

/// What a stored Elasticsearch metadata document is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElasticsearchMetadataKind {
    /// A composable index template (`_index_template`).
    IndexTemplate,
    /// A legacy index template (`_template`).
    LegacyTemplate,
    /// The mappings given when an index was created (`PUT /<index>`).
    Index,
    /// A data stream created with `PUT /_data_stream/<name>` or by its first write.
    DataStream,
}

impl ElasticsearchMetadataKind {
    /// The value stored in the `kind` column. Persisted: do not change.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::IndexTemplate => "index_template",
            Self::LegacyTemplate => "template",
            Self::Index => "index",
            Self::DataStream => "data_stream",
        }
    }
}

fn elasticsearch_metadata_not_supported<T>() -> Result<T> {
    crate::error::NotSupportedSnafu {
        feat: "Elasticsearch metadata",
    }
    .fail()
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DashboardDefinition {
    pub name: String,
    pub definition: String,
}

use crate::error::Result;
use crate::http::jaeger::QueryTraceParams;
use crate::influxdb::InfluxdbRequest;
use crate::opentsdb::codec::DataPoint;
use crate::request_memory_limiter::ServerMemoryLimiter;
pub type OpentsdbProtocolHandlerRef = Arc<dyn OpentsdbProtocolHandler + Send + Sync>;
pub type InfluxdbLineProtocolHandlerRef = Arc<dyn InfluxdbLineProtocolHandler + Send + Sync>;
pub type PromStoreProtocolHandlerRef = Arc<dyn PromStoreProtocolHandler + Send + Sync>;
pub type OpenTelemetryProtocolHandlerRef = Arc<dyn OpenTelemetryProtocolHandler + Send + Sync>;
pub type PipelineHandlerRef = Arc<dyn PipelineHandler + Send + Sync>;
pub type LogQueryHandlerRef = Arc<dyn LogQueryHandler + Send + Sync>;
pub type JaegerQueryHandlerRef = Arc<dyn JaegerQueryHandler + Send + Sync>;

#[derive(Debug, Default, Clone)]
pub struct TraceIngestOutcome {
    pub write_cost: usize,
    pub accepted_spans: usize,
    pub rejected_spans: usize,
    pub error_message: Option<String>,
}

/// Result of ingesting one OTLP metrics request or Arrow batch.
#[derive(Debug, Default, Clone)]
pub struct MetricsIngestOutcome {
    pub write_cost: usize,
    pub accepted_data_points: i64,
    pub rejected_data_points: i64,
    pub error_message: Option<String>,
}

#[async_trait]
pub trait InfluxdbLineProtocolHandler {
    async fn exec(&self, request: InfluxdbRequest, ctx: QueryContextRef) -> Result<Output>;
}

#[async_trait]
pub trait OpentsdbProtocolHandler {
    /// Checks all points in one external request before per-point debug execution.
    async fn preflight(&self, data_points: &[DataPoint], ctx: QueryContextRef) -> Result<()>;

    async fn exec(&self, data_points: Vec<DataPoint>, ctx: QueryContextRef) -> Result<usize>;

    /// Executes an ordinary HTTP put with optional batching. Debug callers
    /// retain [`Self::exec`]; the frontend clears HTTP batching selection
    /// there so diagnostic requests preserve direct, per-point error attribution.
    async fn exec_batch(&self, data_points: Vec<DataPoint>, ctx: QueryContextRef) -> Result<usize> {
        self.exec(data_points, ctx).await
    }
}

pub struct PromStoreResponse {
    pub content_type: HeaderValue,
    pub content_encoding: HeaderValue,
    pub resp_metrics: HashMap<String, Value>,
    pub body: Vec<u8>,
}

#[async_trait]
pub trait PromStoreProtocolHandler {
    /// Resolves metric destinations before source identities are attached to exemplars.
    /// Requires pre-write checks and admission to have succeeded for the entire request.
    async fn prepare_metric_write(
        &self,
        _request: RowInsertRequests,
        _ctx: QueryContextRef,
    ) -> Result<PreparedMetricInserts> {
        crate::error::NotSupportedSnafu {
            feat: "metric write preparation",
        }
        .fail()
    }

    /// Executes the same routed metric writes used to resolve exemplar source identities.
    async fn write_prepared_metric(
        &self,
        _request: PreparedMetricInserts,
        _ctx: QueryContextRef,
    ) -> Result<Output> {
        crate::error::NotSupportedSnafu {
            feat: "prepared metric ingestion",
        }
        .fail()
    }

    /// Writes exemplars using table identities captured while preparing the source metrics.
    async fn write_exemplars_with_sources(
        &self,
        exemplars: operator::insert::ExemplarBatch,
        ctx: QueryContextRef,
        _sources: &[TableInfoRef],
    ) -> Result<Output> {
        self.write_exemplars_prepared(exemplars, ctx).await
    }

    async fn write_exemplars_prepared(
        &self,
        _exemplars: operator::insert::ExemplarBatch,
        _ctx: QueryContextRef,
    ) -> Result<Output> {
        crate::error::NotSupportedSnafu {
            feat: "exemplar ingestion",
        }
        .fail()
    }

    /// Runs routing hooks and authorizes both the exemplar destination and source metric tables.
    /// Handlers that accept exemplars must override this; [`Self::pre_write`] only sees metric rows.
    async fn pre_write_exemplars(
        &self,
        _exemplars: &operator::insert::ExemplarBatch,
        _ctx: QueryContextRef,
    ) -> Result<()> {
        crate::error::NotSupportedSnafu {
            feat: "exemplar destination preflight",
        }
        .fail()
    }

    /// Runs pre-write checks/hooks for prometheus remote write requests.
    async fn pre_write(&self, request: &RowInsertRequests, ctx: QueryContextRef) -> Result<()>;

    /// Writes one batch after [`Self::pre_write`] has succeeded for the entire request.
    async fn write_prepared(
        &self,
        request: RowInsertRequests,
        ctx: QueryContextRef,
        with_metric_engine: bool,
    ) -> Result<Output>;

    /// Handling prometheus remote write requests
    async fn write(
        &self,
        request: RowInsertRequests,
        ctx: QueryContextRef,
        with_metric_engine: bool,
    ) -> Result<Output>;

    /// Checks every batch before writing any of them.
    async fn write_all(
        &self,
        requests: Vec<(QueryContextRef, RowInsertRequests)>,
        with_metric_engine: bool,
    ) -> Result<Vec<Result<Output>>>;

    /// Handling prometheus remote read requests
    async fn read(&self, request: ReadRequest, ctx: QueryContextRef) -> Result<PromStoreResponse>;
}

#[async_trait]
pub trait OpenTelemetryProtocolHandler: PipelineHandler {
    /// Handles metrics, reserving row expansion against the transport's limiter.
    /// The accompanying byte count includes permits already held by this request.
    async fn metrics(
        &self,
        request: ExportMetricsServiceRequest,
        ctx: QueryContextRef,
        memory_limiter: Option<(ServerMemoryLimiter, u64)>,
    ) -> Result<MetricsIngestOutcome>;

    /// Handling opentelemetry traces request
    async fn traces(
        &self,
        pipeline_handler: PipelineHandlerRef,
        request: ExportTraceServiceRequest,
        pipeline: PipelineWay,
        pipeline_params: GreptimePipelineParams,
        table_name: String,
        ctx: QueryContextRef,
    ) -> Result<TraceIngestOutcome>;

    async fn logs(
        &self,
        pipeline_handler: PipelineHandlerRef,
        request: ExportLogsServiceRequest,
        pipeline: PipelineWay,
        pipeline_params: GreptimePipelineParams,
        table_name: String,
        ctx: QueryContextRef,
    ) -> Result<Vec<Output>>;
}

/// PipelineHandler is responsible for handling pipeline related requests.
///
/// The "Pipeline" is a series of transformations that can be applied to unstructured
/// data like logs. This handler is responsible to manage pipelines and accept data for
/// processing.
///
/// The pipeline is stored in the database and can be retrieved by its name.
#[async_trait]
pub trait PipelineHandler {
    async fn insert(&self, input: RowInsertRequests, ctx: QueryContextRef) -> Result<Output>;

    /// Checks every batch before inserting any of them.
    async fn insert_all(
        &self,
        inputs: Vec<(QueryContextRef, RowInsertRequests)>,
    ) -> Result<Vec<Result<Output>>>;

    fn check_pipeline_query_permission(
        &self,
        query_ctx: &QueryContextRef,
        name: Option<&str>,
    ) -> Result<()>;

    /// Loads a compiled pipeline for execution.
    ///
    /// This intentionally does not check pipeline-query permission: users with
    /// write-only permission can ingest through an existing pipeline. Inspection
    /// and preview callers must check query permission first; ingestion enforces
    /// write and table-target permissions separately.
    async fn get_pipeline(
        &self,
        name: &str,
        version: PipelineVersion,
        query_ctx: QueryContextRef,
    ) -> Result<Arc<Pipeline>>;

    async fn insert_pipeline(
        &self,
        name: &str,
        content_type: &str,
        pipeline: &str,
        query_ctx: QueryContextRef,
    ) -> Result<PipelineInfo>;

    async fn delete_pipeline(
        &self,
        name: &str,
        version: PipelineVersion,
        query_ctx: QueryContextRef,
    ) -> Result<Option<()>>;

    async fn get_table(
        &self,
        table: &str,
        query_ctx: &QueryContext,
    ) -> std::result::Result<Option<Arc<table::Table>>, catalog::error::Error>;

    /// Returns the server's pipeline options.
    fn pipeline_options(&self) -> &PipelineOptions;

    //// Build a pipeline from a string.
    fn build_pipeline(&self, pipeline: &str) -> Result<Pipeline>;

    /// Stores an Elasticsearch metadata document, replacing the stored one with the same
    /// kind, database and name.
    async fn put_elasticsearch_metadata(
        &self,
        _kind: ElasticsearchMetadataKind,
        _db: &str,
        _name: &str,
        _body: &str,
        _query_ctx: QueryContextRef,
    ) -> Result<()> {
        elasticsearch_metadata_not_supported()
    }

    /// Returns the `(name, body)` of the stored documents of a kind in a database, or only
    /// the one with `name`.
    async fn list_elasticsearch_metadata(
        &self,
        _kind: ElasticsearchMetadataKind,
        _db: &str,
        _name: Option<&str>,
        _query_ctx: QueryContextRef,
    ) -> Result<Vec<(String, String)>> {
        elasticsearch_metadata_not_supported()
    }

    /// Deletes a stored document. Returns whether it existed.
    async fn delete_elasticsearch_metadata(
        &self,
        _kind: ElasticsearchMetadataKind,
        _db: &str,
        _name: &str,
        _query_ctx: QueryContextRef,
    ) -> Result<bool> {
        elasticsearch_metadata_not_supported()
    }

    /// Get a original pipeline by name.
    async fn get_pipeline_str(
        &self,
        name: &str,
        version: PipelineVersion,
        query_ctx: QueryContextRef,
    ) -> Result<(String, TimestampNanosecond)>;
}

/// Handling dashboard as code CRUD
pub type DashboardHandlerRef = Arc<dyn DashboardHandler + Send + Sync>;

#[async_trait]
pub trait DashboardHandler {
    async fn save(&self, name: &str, definition: &str, ctx: QueryContextRef) -> Result<()>;

    async fn list(&self, ctx: QueryContextRef) -> Result<Vec<DashboardDefinition>>;

    async fn delete(&self, name: &str, ctx: QueryContextRef) -> Result<()>;
}

/// Handle log query requests.
#[async_trait]
pub trait LogQueryHandler {
    /// Execute a log query.
    async fn query(&self, query: LogQuery, ctx: QueryContextRef) -> Result<Output>;

    /// Get catalog manager.
    fn catalog_manager(&self, ctx: &QueryContext) -> Result<&dyn CatalogManager>;
}

/// Handle Jaeger query requests.
#[async_trait]
pub trait JaegerQueryHandler {
    /// Get trace services. It's used for `/api/services` API.
    async fn get_services(&self, ctx: QueryContextRef) -> Result<Output>;

    /// Get Jaeger operations. It's used for `/api/operations` and `/api/services/{service_name}/operations` API.
    async fn get_operations(
        &self,
        ctx: QueryContextRef,
        service_name: &str,
        span_kind: Option<&str>,
    ) -> Result<Output>;

    /// Retrieves a trace by its unique identifier.
    ///
    /// This method is used to handle requests to the `/api/traces/{trace_id}` endpoint.
    /// It accepts optional `start_time` and `end_time` parameters in nanoseconds to filter the trace data within a specific time range.
    async fn get_trace(
        &self,
        ctx: QueryContextRef,
        trace_id: &str,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<Output>;

    /// Find traces by query params. It's used for `/api/traces` API.
    async fn find_traces(
        &self,
        ctx: QueryContextRef,
        query_params: QueryTraceParams,
    ) -> Result<Output>;
}

/// Handler for the PostgreSQL `COPY ... FROM STDIN` (copy-in) sub-protocol.
///
/// The servers layer owns the wire protocol and data parsing; this trait is
/// the boundary to catalog lookup and ingestion, implemented by the
/// frontend instance.
#[async_trait]
pub trait CopyInHandler: Send + Sync {
    /// Resolves the target table of a COPY and returns its metadata, or
    /// `None` when the table does not exist. Implementations should also
    /// enforce the write permission for the table here so unauthorized
    /// copies fail before any data is transferred.
    async fn copy_in_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        query_ctx: QueryContextRef,
    ) -> Result<Option<TableInfoRef>>;

    /// Validates that a COPY target's resolved catalog/schema is within
    /// the session's allowed scope, before any data is transferred.
    /// Enforces the `disallow_cross_catalog_query` restriction for
    /// targets that leave the session's catalog — the same restriction
    /// SQL INSERT and `copy_in_table` enforce. A no-op when the
    /// restriction is disabled.
    async fn copy_in_validate_scope(
        &self,
        catalog: &str,
        schema: &str,
        query_ctx: QueryContextRef,
    ) -> Result<()>;

    /// Ingests Arrow batches through the same bulk path as Flight DoPut.
    /// The COPY transport owns framing and memory admission; implementations
    /// retain stream-level authorization and schema reconciliation.
    fn copy_in_arrow(
        &self,
        _stream: crate::grpc::flight::PutRecordBatchRequestStream,
        _query_ctx: QueryContextRef,
    ) -> Result<
        futures::stream::BoxStream<'static, Result<common_grpc::flight::do_put::DoPutResponse>>,
    > {
        crate::error::NotSupportedSnafu {
            feat: "Arrow COPY ingestion",
        }
        .fail()
    }

    /// Inserts a parsed batch produced by a COPY stream. Returns the
    /// number of affected rows.
    async fn copy_in_insert(
        &self,
        requests: RowInsertRequests,
        query_ctx: QueryContextRef,
    ) -> Result<Output>;
}

pub type CopyInHandlerRef = Arc<dyn CopyInHandler + Send + Sync>;
