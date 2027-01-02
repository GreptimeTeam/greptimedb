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

mod exemplar;

use std::sync::Arc;

use api::prom_store::remote::ReadRequest;
use api::v1::RowInsertRequests;
use async_trait::async_trait;
use axum::Extension;
use axum::body::Bytes;
use axum::extract::{Query, State};
#[cfg(test)]
use axum::http::header;
use axum::http::{Extensions, HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum_extra::TypedHeader;
use common_catalog::consts::DEFAULT_SCHEMA_NAME;
use common_error::ext::BoxedError;
use common_memory_manager::OnExhaustedPolicy;
use common_query::prelude::GREPTIME_PHYSICAL_TABLE;
use common_telemetry::tracing;
use mime_guess::mime;
use pipeline::util::to_pipeline_version;
use pipeline::{ContextReq, PipelineDefinition};
use prometheus::HistogramTimer;
use prost::Message;
use serde::{Deserialize, Serialize};
use session::context::{Channel, QueryContext, QueryContextRef};
use session::hints::EXPERIMENTAL_NARTHEX_EXTENSION_KEY;
use session::protocol_ctx::{PromStoreCtx, ProtocolCtx};
use snafu::IntoError;
use snafu::prelude::*;
use table::requests::{
    METADATA_QUALITY_INFERRED, SEMANTIC_METRIC_METADATA_QUALITY, SEMANTIC_PER_TABLE_INDEX_KEY,
    SEMANTIC_SIGNAL_TYPE, SEMANTIC_SOURCE, SEMANTIC_SOURCE_VERSION, SIGNAL_TYPE_METRIC,
    SOURCE_PROMETHEUS,
};

use crate::batcher::logical_table::LogicalTablePendingRowsBatcher;
use crate::error::{self, InternalSnafu, PipelineSnafu, Result};
use crate::http::extractor::PipelineInfo;
use crate::http::header::{CONTENT_TYPE_PROTOBUF_STR, write_cost_header_map};
use crate::http::memory_limit::BodyMemoryAccounting;
use crate::prom_remote_write::decode::PromSeriesProcessor;
use crate::prom_remote_write::validation::PromValidationMode;
use crate::prom_remote_write::{
    self, REMOTE_WRITE_V1_VERSION, REMOTE_WRITE_V2_VERSION, decode_remote_write_request,
    decode_remote_write_v2,
};
use crate::prom_store::{MAX_DECOMPRESSED_REQUEST_SIZE, snappy_decompress_limited};
use crate::query_handler::{PipelineHandlerRef, PromStoreProtocolHandlerRef, PromStoreResponse};
use crate::request_memory_limiter::ServerMemoryLimiter;

pub use servers_api::http::prom_store::PHYSICAL_TABLE_PARAM;
pub const DEFAULT_ENCODING: &str = "snappy";
pub const VM_ENCODING: &str = "zstd";
pub const VM_PROTO_VERSION: &str = "1";
const REMOTE_WRITE_V1_PROTO: &str = "prometheus.WriteRequest";
const REMOTE_WRITE_V2_PROTO: &str = "io.prometheus.write.v2.Request";
const CONTENT_TYPE_PROTO_PARAM: &str = "proto";
const REMOTE_WRITE_V2_SAMPLES_WRITTEN_HEADER: &str = "x-prometheus-remote-write-samples-written";
const REMOTE_WRITE_V2_HISTOGRAMS_WRITTEN_HEADER: &str =
    "x-prometheus-remote-write-histograms-written";
const REMOTE_WRITE_V2_EXEMPLARS_WRITTEN_HEADER: &str =
    "x-prometheus-remote-write-exemplars-written";

#[derive(Clone)]
pub struct PromStoreState {
    pub prom_store_handler: PromStoreProtocolHandlerRef,
    pub pipeline_handler: Option<PipelineHandlerRef>,
    pub prom_store_with_metric_engine: bool,
    pub store_exemplars: bool,
    pub prom_validation_mode: PromValidationMode,
    pub pending_rows_batcher: Option<Arc<LogicalTablePendingRowsBatcher>>,
    /// Shared request-memory limiter used to charge decompressed remote
    /// read/write bodies against the aggregate quota.
    pub memory_limiter: ServerMemoryLimiter,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RemoteWriteQuery {
    pub db: Option<String>,
    /// Specify which physical table to use for storing metrics.
    /// This only works on remote write requests.
    pub physical_table: Option<String>,
    /// For VictoriaMetrics modified remote write protocol
    pub get_vm_proto_version: Option<String>,
    /// Writes to Narthex storage. Auto-created physical tables use Narthex, and
    /// rows that would land in an existing non-Narthex table are rejected.
    pub experimental_narthex: Option<bool>,
}

impl Default for RemoteWriteQuery {
    fn default() -> RemoteWriteQuery {
        Self {
            db: Some(DEFAULT_SCHEMA_NAME.to_string()),
            physical_table: Some(GREPTIME_PHYSICAL_TABLE.to_string()),
            get_vm_proto_version: None,
            experimental_narthex: None,
        }
    }
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "remote_write")
)]
pub async fn remote_write(
    State(state): State<PromStoreState>,
    Query(params): Query<RemoteWriteQuery>,
    (Extension(query_ctx), extensions): (Extension<QueryContext>, Extensions),
    content_type: Option<TypedHeader<headers::ContentType>>,
    pipeline_info: PipelineInfo,
    content_encoding: TypedHeader<headers::ContentEncoding>,
    body: Bytes,
) -> Result<axum::response::Response> {
    let is_zstd = content_encoding.contains(VM_ENCODING);
    // Read after Bytes has collected every frame, including chunked-body reservations.
    let body_reserved_bytes = extensions
        .get::<BodyMemoryAccounting>()
        .map_or(0, BodyMemoryAccounting::reserved_bytes);

    // Checked after content negotiation so unsupported requests keep their 415.
    // Without the metric engine, rows go to ordinary tables in the default format.
    let narthex_without_metric_engine =
        params.experimental_narthex == Some(true) && !state.prom_store_with_metric_engine;
    let narthex_error = || {
        error::InvalidParameterSnafu {
            reason: "experimental_narthex requires prom_store.with_metric_engine",
        }
        .build()
    };

    match remote_write_proto(content_type) {
        RemoteWriteProto::V1 => {
            if narthex_without_metric_engine {
                return Err(narthex_error());
            }
            remote_write_v1(
                state,
                params,
                query_ctx,
                pipeline_info,
                is_zstd,
                body,
                body_reserved_bytes,
            )
            .await
        }
        RemoteWriteProto::V2 => {
            if let Some(response) = unsupported_remote_write_v2_encoding_response(&content_encoding)
            {
                return Ok(response);
            }
            if narthex_without_metric_engine {
                return Ok(remote_write_v2_error_response(narthex_error(), 0, 0, 0));
            }
            remote_write_v2(
                state,
                params,
                query_ctx,
                pipeline_info,
                is_zstd,
                body,
                body_reserved_bytes,
            )
            .await
        }
        RemoteWriteProto::Unsupported(content_type) => Ok((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            format!("unsupported prometheus remote write content type: {content_type}"),
        )
            .into_response()),
    }
}

async fn remote_write_v1(
    state: PromStoreState,
    params: RemoteWriteQuery,
    query_ctx: QueryContext,
    pipeline_info: PipelineInfo,
    is_zstd: bool,
    body: Bytes,
    body_reserved_bytes: u64,
) -> Result<axum::response::Response> {
    if let Some(response) = vm_proto_version_response(&params) {
        return Ok(response);
    }

    let (db, query_ctx, _timer) =
        prepare_remote_write_context(&params, query_ctx, REMOTE_WRITE_V1_VERSION);
    let query_ctx = Arc::new(query_ctx);

    match ingest_remote_write_v1(
        &state,
        &db,
        pipeline_info,
        is_zstd,
        query_ctx,
        body,
        body_reserved_bytes,
    )
    .await
    {
        Ok(outcome) => {
            Ok((StatusCode::NO_CONTENT, write_cost_header_map(outcome.cost)).into_response())
        }
        Err(error) => Err(error.error),
    }
}

/// The axum-free core of a remote-write v1 ingestion, shared with
/// `COPY FROM STDIN WITH (FORMAT promwrite)`: decode, convert and write
/// exactly as the HTTP endpoint does.
pub(crate) async fn ingest_remote_write_v1(
    state: &PromStoreState,
    db: &str,
    pipeline_info: PipelineInfo,
    is_zstd: bool,
    query_ctx: QueryContextRef,
    body: Bytes,
    body_reserved_bytes: u64,
) -> std::result::Result<PromWriteResult, PromWriteError> {
    let mut query_ctx = Arc::unwrap_or_clone(query_ctx);
    query_ctx.set_protocol_ctx(ProtocolCtx::PromStore(PromStoreCtx {
        with_metric_engine: state.prom_store_with_metric_engine,
    }));
    let query_ctx = Arc::new(query_ctx);
    let result = ingest_remote_write_v1_inner(
        state,
        pipeline_info,
        is_zstd,
        query_ctx,
        body,
        body_reserved_bytes,
    )
    .await;
    // Account for partial writes as well as successful requests, regardless of transport.
    let (samples, exemplars) = match &result {
        Ok(outcome) => (outcome.written[0], outcome.written[2]),
        Err(error) => (error.rows_written, error.exemplars_written),
    };
    record_remote_write_samples(db, REMOTE_WRITE_V1_VERSION, samples);
    record_remote_write_exemplars(db, REMOTE_WRITE_V1_VERSION, exemplars);
    result
}

async fn ingest_remote_write_v1_inner(
    state: &PromStoreState,
    pipeline_info: PipelineInfo,
    is_zstd: bool,
    query_ctx: QueryContextRef,
    body: Bytes,
    body_reserved_bytes: u64,
) -> std::result::Result<PromWriteResult, PromWriteError> {
    let PromStoreState {
        prom_store_handler,
        pipeline_handler,
        prom_store_with_metric_engine,
        store_exemplars,
        prom_validation_mode,
        pending_rows_batcher,
        memory_limiter,
    } = state;

    let no_progress = |error: error::Error| PromWriteError {
        error,
        rows_written: 0,
        exemplars_written: 0,
    };
    let mut processor = PromSeriesProcessor::default_processor();

    if let Some(pipeline_name) = pipeline_info.pipeline_name {
        let pipeline_def = PipelineDefinition::from_name(
            &pipeline_name,
            to_pipeline_version(pipeline_info.pipeline_version.as_deref())
                .context(PipelineSnafu)
                .map_err(no_progress)?,
            None,
        )
        .context(PipelineSnafu)
        .map_err(no_progress)?;
        let Some(pipeline_handler) = pipeline_handler else {
            return Err(no_progress(error::Error::Internal {
                err_msg: "pipeline handler is not set".to_string(),
            }));
        };

        processor.set_pipeline(pipeline_handler.clone(), query_ctx.clone(), pipeline_def);
    }

    // Keep the decode guards alive until the batches are built: the
    // `TablesBuilder` retains the decompressed buffer as its raw data.
    let (mut decoded, decode_guards) = decode_remote_write_request(
        is_zstd,
        body,
        *prom_validation_mode,
        *store_exemplars,
        &mut processor,
        memory_limiter,
        body_reserved_bytes,
    )
    .await
    .map_err(no_progress)?;

    // Parsing borrows the decode buffer, but row building copies out of it: tag
    // values through `decode_string`, column names through `to_owned`, and the
    // borrowing `col_indexes` dies inside `as_insert_requests`. Nothing below
    // references the buffer, so it need not span the write — the same goes for
    // the decode guards charged against the aggregate memory quota.
    let exemplars = std::mem::take(&mut decoded.exemplars);
    let req = if processor.use_pipeline() {
        drop(decoded);
        processor.exec_pipeline().await.map_err(no_progress)?
    } else {
        let req = decoded.as_insert_requests();
        drop(decoded);
        req
    };
    drop(decode_guards);
    let query_ctx = if exemplars.is_empty() {
        query_ctx
    } else {
        // Reserve for row expansion before copying shared metric names and series labels.
        let bytes = crate::exemplar::estimated_row_bytes(exemplars.values().map(Vec::as_slice))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| {
                no_progress(error::MemoryLimitExceededSnafu.into_error(
                    common_memory_manager::Error::MemoryLimitExceeded {
                        requested_bytes: u64::MAX,
                        limit_bytes: memory_limiter.limit_bytes(),
                    },
                ))
            })?;
        memory_limiter
            .check_request_fits(bytes, body_reserved_bytes)
            .map_err(no_progress)?;
        // Holding body permits while waiting for expansion can stall concurrent requests.
        let reservation = Arc::new(if body_reserved_bytes > 0 {
            memory_limiter
                .try_acquire(bytes)
                .ok_or_else(|| {
                    let source = common_memory_manager::Error::MemoryLimitExceeded {
                        requested_bytes: bytes,
                        limit_bytes: memory_limiter.limit_bytes(),
                    };
                    // Wait-policy contention must remain retryable by Remote Write senders.
                    match memory_limiter.policy() {
                        OnExhaustedPolicy::Wait { .. } => {
                            error::OtherSnafu.into_error(BoxedError::new(source))
                        }
                        OnExhaustedPolicy::Fail => {
                            error::MemoryLimitExceededSnafu.into_error(source)
                        }
                    }
                })
                .map_err(no_progress)?
        } else {
            memory_limiter
                .acquire(bytes)
                .await
                .map_err(prom_remote_write::map_memory_acquire_timeout)
                .map_err(no_progress)?
        });
        let mut ctx = query_ctx.fork();
        ctx.set_write_progress(Arc::new(
            session::write_progress::WriteProgress::with_reservation(
                reservation.granted_bytes(),
                reservation,
            ),
        ));
        Arc::new(ctx)
    };
    let batches = into_prom_write_batches(req, query_ctx.clone());
    if !exemplars.is_empty() {
        let outcome = exemplar::write(
            prom_store_handler.clone(),
            pending_rows_batcher.clone(),
            *prom_store_with_metric_engine,
            batches,
            Vec::new(),
            exemplars,
            query_ctx,
        )
        .await;
        if let Some(error) = outcome.error {
            return Err(PromWriteError {
                error,
                rows_written: outcome.written[0],
                exemplars_written: outcome.written[2],
            });
        }
        return Ok(PromWriteResult {
            written: outcome.written,
            discarded_exemplars: 0,
            cost: outcome.cost,
            accepted: outcome.accepted,
        });
    }

    write_prometheus_rows_with_progress(
        prom_store_handler.clone(),
        pending_rows_batcher.clone(),
        *prom_store_with_metric_engine,
        batches,
    )
    .await
    .map(|outcome| PromWriteResult {
        written: [outcome.rows_written, 0, 0],
        discarded_exemplars: 0,
        cost: outcome.write_cost,
        accepted: false,
    })
}

async fn remote_write_v2(
    state: PromStoreState,
    params: RemoteWriteQuery,
    query_ctx: QueryContext,
    pipeline_info: PipelineInfo,
    is_zstd: bool,
    body: Bytes,
    body_reserved_bytes: u64,
) -> Result<axum::response::Response> {
    if let Some(response) = vm_proto_version_response(&params) {
        return Ok(response);
    }

    // Pipeline processing is not supported for remote write v2 yet. Only the
    // pipeline presence matters, for the exemplar restriction below.
    let has_pipeline = pipeline_info.pipeline_name.is_some();

    let (db, query_ctx, _timer) =
        prepare_remote_write_context(&params, query_ctx, REMOTE_WRITE_V2_VERSION);

    match ingest_remote_write_v2(
        &state,
        &db,
        has_pipeline,
        is_zstd,
        query_ctx,
        body,
        body_reserved_bytes,
    )
    .await
    {
        Ok(PromWriteResult {
            written,
            discarded_exemplars,
            cost,
            accepted,
        }) => {
            let mut headers = write_cost_header_map(cost);
            append_remote_write_v2_written_headers(
                &mut headers,
                written[0],
                written[1],
                written[2].saturating_add(discarded_exemplars),
            );
            let status = if accepted {
                StatusCode::ACCEPTED
            } else {
                StatusCode::NO_CONTENT
            };
            Ok((status, headers).into_response())
        }
        Err(error) => Ok(remote_write_v2_error_response(
            error.error,
            error.samples_written,
            error.histograms_written,
            error.exemplars_written,
        )),
    }
}

/// The axum-free core of a remote-write v2 ingestion, shared with
/// `COPY FROM STDIN WITH (FORMAT promwrite, version 2)`. `db` labels the
/// per-batch write-progress counters exactly as the HTTP route does.
pub(crate) async fn ingest_remote_write_v2(
    state: &PromStoreState,
    db: &str,
    has_pipeline: bool,
    is_zstd: bool,
    query_ctx: QueryContext,
    body: Bytes,
    body_reserved_bytes: u64,
) -> std::result::Result<PromWriteResult, PromWriteV2Error> {
    let PromStoreState {
        prom_store_handler,
        pending_rows_batcher,
        prom_store_with_metric_engine,
        store_exemplars,
        memory_limiter,
        ..
    } = state;

    let mut query_ctx = query_ctx;
    query_ctx.set_protocol_ctx(ProtocolCtx::PromStore(PromStoreCtx {
        with_metric_engine: *prom_store_with_metric_engine,
    }));
    let req = match decode_remote_write_v2(
        is_zstd,
        body,
        *store_exemplars,
        memory_limiter,
        body_reserved_bytes,
    )
    .await
    {
        Ok(req) => req,
        Err(error) => {
            return Err(PromWriteV2Error {
                error,
                samples_written: 0,
                histograms_written: 0,
                exemplars_written: 0,
            });
        }
    };
    let discarded_exemplars = req.discarded_exemplars;
    if has_pipeline && req.exemplar_count > 0 {
        return Err(PromWriteV2Error {
            error: error::NotSupportedSnafu {
                feat: "pipelines with exemplars",
            }
            .build(),
            samples_written: 0,
            histograms_written: 0,
            exemplars_written: 0,
        });
    }
    // The v2 per-series metadata upgrades the written tables' semantic options
    // (metric type/unit, declared quality) at auto-create time.
    if let Some(index) = req.semantic_index.encode(&query_ctx.current_schema()) {
        query_ctx.set_extension(SEMANTIC_PER_TABLE_INDEX_KEY, index);
    }
    if req.exemplar_count > 0 {
        let counter = crate::metrics::PROM_STORE_REMOTE_WRITE_EXEMPLARS
            .with_label_values(&[db, REMOTE_WRITE_V2_VERSION]);
        query_ctx.set_write_progress(Arc::new(
            session::write_progress::WriteProgress::with_reservation(
                req.memory_guard.granted_bytes(),
                req.memory_guard.clone(),
            )
            .with_observer(move |rows| counter.inc_by(rows)),
        ));
    }
    let query_ctx = Arc::new(query_ctx);
    let (sample_count, histogram_count) = (req.sample_count, req.histogram_count);
    let mut sample_batches = into_prom_write_batches(req.samples, query_ctx.clone());
    let mut histogram_batches = into_prom_write_batches(req.histograms, query_ctx.clone());
    for (batches, histogram) in [(&mut sample_batches, false), (&mut histogram_batches, true)] {
        let counter = if histogram {
            crate::metrics::PROM_STORE_REMOTE_WRITE_HISTOGRAMS
                .with_label_values(&[db, REMOTE_WRITE_V2_VERSION])
        } else {
            crate::metrics::PROM_STORE_REMOTE_WRITE_SAMPLES
                .with_label_values(&[db, REMOTE_WRITE_V2_VERSION])
        };
        for (ctx, _) in batches {
            let counter = counter.clone();
            let progress = session::write_progress::WriteProgress::with_reservation(
                req.memory_guard.granted_bytes(),
                req.memory_guard.clone(),
            )
            .with_observer(move |rows| counter.inc_by(rows));
            let mut fork = ctx.fork();
            fork.set_write_progress(Arc::new(progress));
            *ctx = Arc::new(fork);
        }
    }
    if req.exemplar_count > 0 {
        let outcome = exemplar::write(
            prom_store_handler.clone(),
            pending_rows_batcher.clone(),
            *prom_store_with_metric_engine,
            sample_batches,
            histogram_batches,
            req.exemplars,
            query_ctx,
        )
        .await;
        if let Some(error) = outcome.error {
            return Err(PromWriteV2Error {
                error,
                samples_written: outcome.written[0],
                histograms_written: outcome.written[1],
                exemplars_written: outcome.written[2],
            });
        }
        return Ok(PromWriteResult {
            written: outcome.written,
            discarded_exemplars,
            cost: outcome.cost,
            accepted: outcome.accepted,
        });
    }
    let outcome = write_prometheus_v2_rows_with_progress(
        prom_store_handler.clone(),
        pending_rows_batcher.clone(),
        *prom_store_with_metric_engine,
        sample_batches,
        histogram_batches,
    )
    .await?;
    debug_assert!(outcome.samples_written <= sample_count);
    debug_assert!(outcome.histograms_written <= histogram_count);
    Ok(PromWriteResult {
        written: [outcome.samples_written, outcome.histograms_written, 0],
        discarded_exemplars,
        cost: outcome.write_cost,
        accepted: outcome.accepted,
    })
}

fn vm_proto_version_response(params: &RemoteWriteQuery) -> Option<axum::response::Response> {
    params
        .get_vm_proto_version
        .as_ref()
        .map(|_| VM_PROTO_VERSION.into_response())
}

/// Returns the context still un-shared so the caller can attach
/// request-derived extensions (the v2 per-table metadata index) before
/// wrapping it in an `Arc`.
fn prepare_remote_write_context(
    params: &RemoteWriteQuery,
    mut query_ctx: QueryContext,
    remote_write_version: &str,
) -> (String, QueryContext, HistogramTimer) {
    let db = params.db.clone().unwrap_or_default();
    query_ctx.set_channel(Channel::Prometheus);
    stamp_remote_write_extensions(
        &mut query_ctx,
        params.physical_table.as_deref(),
        remote_write_version,
    );
    if params.experimental_narthex == Some(true) {
        query_ctx.set_extension(EXPERIMENTAL_NARTHEX_EXTENSION_KEY, "true");
    }
    let timer = crate::metrics::METRIC_HTTP_PROM_STORE_WRITE_ELAPSED
        .with_label_values(&[db.as_str(), remote_write_version])
        .start_timer();

    (db, query_ctx, timer)
}

/// Stamps the remote-write context extensions shared by the HTTP
/// endpoint and COPY FROM STDIN: physical table and the Prometheus
/// semantic identity the batched and direct write paths both rely on.
pub(crate) fn stamp_remote_write_extensions(
    query_ctx: &mut QueryContext,
    physical_table: Option<&str>,
    remote_write_version: &str,
) {
    let physical_table = physical_table
        .map(String::from)
        .unwrap_or_else(|| GREPTIME_PHYSICAL_TABLE.to_string());
    query_ctx.set_extension(PHYSICAL_TABLE_PARAM, physical_table);
    // Stamp the Prometheus metric identity here, before `as_req_iter` splits into the
    // batched and direct write paths, so both inherit it (the batched path bypasses
    // `PromStoreProtocolHandler::write`). Prometheus remote-write metadata is weak
    // here, so the type is inferred from naming; v2 upgrades tables whose series
    // carry inline metadata via the per-table index.
    query_ctx.set_extension(SEMANTIC_SIGNAL_TYPE, SIGNAL_TYPE_METRIC);
    query_ctx.set_extension(SEMANTIC_SOURCE, SOURCE_PROMETHEUS);
    query_ctx.set_extension(SEMANTIC_SOURCE_VERSION, remote_write_version);
    query_ctx.set_extension(SEMANTIC_METRIC_METADATA_QUALITY, METADATA_QUALITY_INFERRED);
}

struct PromWriteOutcome {
    write_cost: usize,
    rows_written: u64,
}

pub(crate) struct PromWriteError {
    pub(crate) error: error::Error,
    pub(crate) rows_written: u64,
    pub(crate) exemplars_written: u64,
}

/// Transport-independent remote-write outcome for samples, histograms and exemplars.
pub(crate) struct PromWriteResult {
    /// Written counts, or accepted counts when v2 asynchronous batching is enabled.
    pub(crate) written: [u64; 3],
    /// Intentionally discarded exemplars acknowledged only on HTTP success, excluded from `written`.
    pub(crate) discarded_exemplars: u64,
    pub(crate) cost: usize,
    pub(crate) accepted: bool,
}

struct PromWriteV2Outcome {
    accepted: bool,
    write_cost: usize,
    samples_written: u64,
    histograms_written: u64,
}

pub(crate) struct PromWriteV2Error {
    pub(crate) error: error::Error,
    pub(crate) samples_written: u64,
    pub(crate) histograms_written: u64,
    pub(crate) exemplars_written: u64,
}

type PromWriteBatch = (QueryContextRef, RowInsertRequests);

#[async_trait]
trait PromWriteBatcher: Send + Sync {
    async fn submit(&self, requests: RowInsertRequests, ctx: QueryContextRef) -> Result<u64>;
}

#[async_trait]
impl PromWriteBatcher for LogicalTablePendingRowsBatcher {
    async fn submit(&self, requests: RowInsertRequests, ctx: QueryContextRef) -> Result<u64> {
        LogicalTablePendingRowsBatcher::submit(self, requests, ctx).await
    }
}

fn into_prom_write_batches(req: ContextReq, query_ctx: QueryContextRef) -> Vec<PromWriteBatch> {
    req.as_req_iter(query_ctx).collect()
}

async fn preflight_prometheus_rows(
    prom_store_handler: &PromStoreProtocolHandlerRef,
    batches: &mut [PromWriteBatch],
) -> Result<()> {
    for (ctx, reqs) in batches.iter_mut() {
        prom_store_handler.pre_write(reqs, ctx.clone()).await?;
        // Detach from context clones retained by pre-write hooks so the checked
        // schema cannot change before this prepared batch is written.
        *ctx = Arc::new(ctx.fork());
    }
    operator::insert::admit_row_insert_batches(batches)
        .await
        .map_err(BoxedError::new)
        .context(error::ExecuteGrpcQuerySnafu)?;
    Ok(())
}

/// Writes preflighted PRW batches and keeps the number of persisted rows on error.
///
/// The v2 handler uses that partial progress to return Prometheus' written
/// sample/histogram headers even when a later table write fails.
async fn write_prometheus_rows_with_progress(
    prom_store_handler: PromStoreProtocolHandlerRef,
    pending_rows_batcher: Option<Arc<LogicalTablePendingRowsBatcher>>,
    prom_store_with_metric_engine: bool,
    mut batches: Vec<PromWriteBatch>,
) -> std::result::Result<PromWriteOutcome, PromWriteError> {
    if prom_store_with_metric_engine && let Some(batcher) = pending_rows_batcher {
        // Preflight before the bulk eligibility decision: pre_write hooks
        // may redirect the contexts (e.g. to a per-tenant schema), so
        // eligibility must be evaluated against the prepared batches —
        // and the fallback below reuses them without re-running hooks or
        // admission.
        preflight_prometheus_rows(&prom_store_handler, &mut batches)
            .await
            .map_err(|error| PromWriteError {
                error,
                rows_written: 0,
                exemplars_written: 0,
            })?;
        // Destinations bound to another physical table must stay on the
        // ordinary insert path, which routes per destination; time index
        // units need no check — the bulk encode converts each request to
        // its destination's unit.
        if batcher
            .accepts_bulk_destinations(batches.iter().map(|(ctx, request)| (ctx, request)))
            .await
        {
            let mut rows_written = 0;
            for (temp_ctx, reqs) in batches {
                let rows =
                    batcher
                        .submit(reqs, temp_ctx)
                        .await
                        .map_err(|error| PromWriteError {
                            error,
                            rows_written,
                            exemplars_written: 0,
                        })?;
                rows_written += rows;
            }
            return Ok(PromWriteOutcome {
                write_cost: 0,
                rows_written,
            });
        }
        return write_prepared_prometheus_rows_with_progress(
            prom_store_handler,
            batches,
            prom_store_with_metric_engine,
        )
        .await;
    }

    let row_counts = batches
        .iter()
        .map(|(_, request)| prom_write_row_count(request))
        .collect::<Vec<_>>();
    let batch_count = batches.len();
    let outputs = prom_store_handler
        .write_all(batches, prom_store_with_metric_engine)
        .await
        .map_err(|error| PromWriteError {
            error,
            rows_written: 0,
            exemplars_written: 0,
        })?;
    let output_count = outputs.len();
    let mut write_cost = 0;
    let mut rows_written = 0;
    for (output, rows) in outputs.into_iter().zip(row_counts) {
        let output = output.map_err(|error| PromWriteError {
            error,
            rows_written,
            exemplars_written: 0,
        })?;
        write_cost += output.meta.cost;
        rows_written += rows;
    }
    if output_count != batch_count {
        return Err(PromWriteError {
            error: incomplete_prom_write_error(),
            rows_written,
            exemplars_written: 0,
        });
    }

    Ok(PromWriteOutcome {
        write_cost,
        rows_written,
    })
}

/// Writes already-preflighted batches through the ordinary (prepared) write
/// path; the pre_write hooks and admission have already run.
async fn write_prepared_prometheus_rows_with_progress(
    prom_store_handler: PromStoreProtocolHandlerRef,
    batches: Vec<PromWriteBatch>,
    prom_store_with_metric_engine: bool,
) -> std::result::Result<PromWriteOutcome, PromWriteError> {
    let mut write_cost = 0;
    let mut rows_written = 0;
    for (ctx, request) in batches {
        let rows = prom_write_row_count(&request);
        let output = prom_store_handler
            .write_prepared(request, ctx, prom_store_with_metric_engine)
            .await
            .map_err(|error| PromWriteError {
                error,
                rows_written,
                exemplars_written: 0,
            })?;
        write_cost += output.meta.cost;
        rows_written += rows;
    }
    Ok(PromWriteOutcome {
        write_cost,
        rows_written,
    })
}

async fn write_prometheus_v2_rows_with_progress(
    prom_store_handler: PromStoreProtocolHandlerRef,
    pending_rows_batcher: Option<Arc<LogicalTablePendingRowsBatcher>>,
    prom_store_with_metric_engine: bool,
    sample_batches: Vec<PromWriteBatch>,
    histogram_batches: Vec<PromWriteBatch>,
) -> std::result::Result<PromWriteV2Outcome, PromWriteV2Error> {
    let sample_batch_count = sample_batches.len();
    let mut batches = sample_batches;
    batches.extend(histogram_batches);
    preflight_prometheus_rows(&prom_store_handler, &mut batches)
        .await
        .map_err(|error| PromWriteV2Error {
            error,
            samples_written: 0,
            histograms_written: 0,
            exemplars_written: 0,
        })?;
    let batcher = if prom_store_with_metric_engine
        && let Some(batcher) = pending_rows_batcher.as_ref()
        && batcher
            .accepts_bulk_destinations(
                batches[..sample_batch_count]
                    .iter()
                    .map(|(ctx, request)| (ctx, request)),
            )
            .await
    {
        Some(batcher.as_ref() as &dyn PromWriteBatcher)
    } else {
        None
    };
    write_batched_prometheus_v2_rows_with_progress(
        prom_store_handler,
        batcher,
        prom_store_with_metric_engine,
        sample_batch_count,
        batches,
    )
    .await
}

async fn write_batched_prometheus_v2_rows_with_progress(
    prom_store_handler: PromStoreProtocolHandlerRef,
    batcher: Option<&dyn PromWriteBatcher>,
    prom_store_with_metric_engine: bool,
    sample_batch_count: usize,
    mut batches: Vec<PromWriteBatch>,
) -> std::result::Result<PromWriteV2Outcome, PromWriteV2Error> {
    let progress = batches
        .iter_mut()
        .map(|(ctx, _)| {
            if ctx.write_progress().is_none() {
                let mut fork = ctx.fork();
                fork.set_write_progress(
                    Arc::new(session::write_progress::WriteProgress::default()),
                );
                *ctx = Arc::new(fork);
            }
            ctx.write_progress().cloned().unwrap_or_default()
        })
        .collect::<Vec<_>>();
    let counts = || {
        let samples = progress[..sample_batch_count]
            .iter()
            .map(|p| p.written())
            .sum();
        let histograms = progress[sample_batch_count..]
            .iter()
            .map(|p| p.written())
            .sum();
        (samples, histograms)
    };
    let mut write_cost = 0;
    let mut samples_accepted = 0;
    let mut histograms_accepted = 0;
    for (index, (ctx, requests)) in batches.into_iter().enumerate() {
        let result = if index < sample_batch_count
            && let Some(batcher) = batcher
        {
            batcher
                .submit(requests, ctx)
                .await
                .map(|rows| (rows, 0, false))
        } else {
            prom_store_handler
                .write_prepared(requests, ctx, prom_store_with_metric_engine)
                .await
                .map(|output| {
                    let pending = !output.meta.write_completions.is_empty();
                    let (rows, cost) = output.extract_rows_and_cost();
                    (rows as u64, cost, pending)
                })
        };
        match result {
            Ok((rows, cost, pending)) => {
                write_cost += cost;
                if index < sample_batch_count {
                    samples_accepted += rows;
                } else {
                    histograms_accepted += rows;
                }
                if pending {
                    progress[index].mark_accepted();
                }
                if !progress[index].accepted() {
                    progress[index].confirm(rows);
                }
            }
            Err(error) => {
                for progress in &progress {
                    progress.wait().await;
                }
                let (samples_written, histograms_written) = counts();
                return Err(PromWriteV2Error {
                    error,
                    samples_written,
                    histograms_written,
                    exemplars_written: 0,
                });
            }
        }
    }
    Ok(PromWriteV2Outcome {
        write_cost,
        // PRW counts accepted rows on success; errors above report confirmed storage writes.
        samples_written: samples_accepted,
        histograms_written: histograms_accepted,
        accepted: progress.iter().any(|p| p.accepted()),
    })
}

fn prom_write_row_count(request: &RowInsertRequests) -> u64 {
    request
        .inserts
        .iter()
        .filter_map(|insert| insert.rows.as_ref().map(|rows| rows.rows.len() as u64))
        .sum()
}

fn incomplete_prom_write_error() -> error::Error {
    InternalSnafu {
        err_msg: "prometheus write handler returned before processing every batch".to_string(),
    }
    .build()
}

fn record_remote_write_samples(db: &str, version: &str, rows: u64) {
    if rows == 0 {
        return;
    }
    crate::metrics::PROM_STORE_REMOTE_WRITE_SAMPLES
        .with_label_values(&[db, version])
        .inc_by(rows);
}

fn record_remote_write_exemplars(db: &str, version: &str, rows: u64) {
    if rows != 0 {
        crate::metrics::PROM_STORE_REMOTE_WRITE_EXEMPLARS
            .with_label_values(&[db, version])
            .inc_by(rows);
    }
}

fn remote_write_v2_error_response(
    error: error::Error,
    samples: u64,
    histograms: u64,
    exemplars: u64,
) -> axum::response::Response {
    let mut response = error.into_response();
    append_remote_write_v2_written_headers(response.headers_mut(), samples, histograms, exemplars);
    response
}

fn append_remote_write_v2_written_headers(
    headers: &mut HeaderMap,
    samples: u64,
    histograms: u64,
    exemplars: u64,
) {
    headers.insert(
        REMOTE_WRITE_V2_SAMPLES_WRITTEN_HEADER,
        HeaderValue::from_str(&samples.to_string()).expect("u64 header value is valid"),
    );
    headers.insert(
        REMOTE_WRITE_V2_HISTOGRAMS_WRITTEN_HEADER,
        HeaderValue::from_str(&histograms.to_string()).expect("u64 header value is valid"),
    );
    headers.insert(
        REMOTE_WRITE_V2_EXEMPLARS_WRITTEN_HEADER,
        HeaderValue::from_str(&exemplars.to_string()).expect("u64 header value is valid"),
    );
}

enum RemoteWriteProto {
    V1,
    V2,
    Unsupported(mime::Mime),
}

// ref: https://github.com/prometheus/client_golang/blob/74560058a7af7a695db8196c8e84a0754032c6af/exp/api/remote/remote_api.go#L544
fn remote_write_proto(content_type: Option<TypedHeader<headers::ContentType>>) -> RemoteWriteProto {
    let Some(TypedHeader(content_type)) = content_type else {
        return RemoteWriteProto::V1;
    };

    let mime_type: mime::Mime = content_type.into();
    if !mime_type
        .essence_str()
        .eq_ignore_ascii_case(CONTENT_TYPE_PROTOBUF_STR)
    {
        return RemoteWriteProto::Unsupported(mime_type);
    }

    for (name, value) in mime_type.params() {
        if !name.as_str().eq_ignore_ascii_case(CONTENT_TYPE_PROTO_PARAM) {
            continue;
        }

        return match value.as_str() {
            REMOTE_WRITE_V1_PROTO => RemoteWriteProto::V1,
            REMOTE_WRITE_V2_PROTO => RemoteWriteProto::V2,
            _ => RemoteWriteProto::Unsupported(mime_type.clone()),
        };
    }

    RemoteWriteProto::V1
}

fn unsupported_remote_write_v2_encoding_response(
    content_encoding: &headers::ContentEncoding,
) -> Option<axum::response::Response> {
    if content_encoding.contains(DEFAULT_ENCODING) || content_encoding.contains(VM_ENCODING) {
        return None;
    }

    Some((
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        format!(
            "unsupported prometheus remote write content encoding: only {DEFAULT_ENCODING} and {VM_ENCODING} are supported"
        ),
    )
        .into_response())
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "remote_read")
)]
pub async fn remote_read(
    State(state): State<PromStoreState>,
    Query(params): Query<RemoteWriteQuery>,
    Extension(mut query_ctx): Extension<QueryContext>,
    body: Bytes,
) -> Result<PromStoreResponse> {
    let db = params.db.clone().unwrap_or_default();
    query_ctx.set_channel(Channel::Prometheus);

    let request = decode_remote_read_request(body, &state.memory_limiter).await?;

    let query_ctx = Arc::new(query_ctx);
    let _timer = crate::metrics::METRIC_HTTP_PROM_STORE_READ_ELAPSED
        .with_label_values(&[db.as_str()])
        .start_timer();

    state.prom_store_handler.read(request, query_ctx).await
}

async fn decode_remote_read_request(
    body: Bytes,
    limiter: &ServerMemoryLimiter,
) -> Result<ReadRequest> {
    // Holds the memory permits for the decompressed bytes until the protobuf
    // decoding is finished.
    let buf =
        snappy_decompress_limited(&body[..], MAX_DECOMPRESSED_REQUEST_SIZE, limiter, 0).await?;

    ReadRequest::decode(&buf[..]).context(error::DecodePromRemoteRequestSnafu)
}

#[cfg(test)]
mod exemplar_accounting_tests {
    use super::*;
    use crate::http::{HttpOptions, HttpServerBuilder};
    use crate::query_handler::PromStoreProtocolHandler;
    use common_memory_manager::OnExhaustedPolicy;
    use common_query::Output;
    use tower::ServiceExt;

    use axum::body::Body;
    use axum::http::Request;

    /// Reports written rows without touching counters, with an optional exemplar
    /// failure, so ingestion accounting can be observed in isolation.
    pub(crate) struct RecordingHandler {
        pub(crate) fail_exemplars: bool,
    }

    #[async_trait]
    impl PromStoreProtocolHandler for RecordingHandler {
        async fn pre_write(&self, _: &RowInsertRequests, _: QueryContextRef) -> Result<()> {
            Ok(())
        }
        async fn pre_write_exemplars(
            &self,
            _: &operator::insert::ExemplarBatch,
            _: QueryContextRef,
        ) -> Result<()> {
            Ok(())
        }
        async fn write_exemplars_prepared(
            &self,
            exemplars: operator::insert::ExemplarBatch,
            _: QueryContextRef,
        ) -> Result<Output> {
            if self.fail_exemplars {
                return Err(crate::error::NotSupportedSnafu {
                    feat: "injected failure",
                }
                .build());
            }
            Ok(Output::new_with_affected_rows(exemplars.len()))
        }
        async fn write_prepared(
            &self,
            request: RowInsertRequests,
            _: QueryContextRef,
            _: bool,
        ) -> Result<Output> {
            Ok(Output::new_with_affected_rows(
                prom_write_row_count(&request) as usize,
            ))
        }
        async fn write(&self, _: RowInsertRequests, _: QueryContextRef, _: bool) -> Result<Output> {
            unreachable!()
        }
        async fn write_all(&self, _: Vec<PromWriteBatch>, _: bool) -> Result<Vec<Result<Output>>> {
            unreachable!()
        }
        async fn read(&self, _: ReadRequest, _: QueryContextRef) -> Result<PromStoreResponse> {
            unreachable!()
        }
    }

    async fn post_v1_exemplars(
        db: &str,
        handler: Arc<RecordingHandler>,
        sample_count: usize,
        exemplar_count: usize,
        through_http: bool,
    ) -> StatusCode {
        use api::prom_store::remote;

        let request = remote::WriteRequest {
            // Separate sources keep sample writes on write_prepared rather than
            // requiring the stub to resolve real metric-engine table identities.
            timeseries: vec![
                remote::TimeSeries {
                    labels: vec![remote::Label {
                        name: "__name__".into(),
                        value: "counter_test_samples".into(),
                    }],
                    samples: (0..sample_count)
                        .map(|i| remote::Sample {
                            value: i as f64,
                            timestamp: i as i64,
                        })
                        .collect(),
                    ..Default::default()
                },
                remote::TimeSeries {
                    labels: vec![remote::Label {
                        name: "__name__".into(),
                        value: "counter_test_metric".into(),
                    }],
                    exemplars: vec![remote::Exemplar::default(); exemplar_count],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let body = crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
        let memory_limiter = ServerMemoryLimiter::new(1024 * 1024, OnExhaustedPolicy::Fail);
        if !through_http {
            let state = PromStoreState {
                prom_store_handler: handler,
                pipeline_handler: None,
                prom_store_with_metric_engine: true,
                store_exemplars: true,
                prom_validation_mode: PromValidationMode::Strict,
                pending_rows_batcher: None,
                memory_limiter,
            };
            let result = ingest_remote_write_v1(
                &state,
                db,
                PipelineInfo {
                    pipeline_name: None,
                    pipeline_version: None,
                    pipeline_params: Default::default(),
                },
                false,
                QueryContext::arc(),
                Bytes::from(body),
                0,
            )
            .await;
            return if result.is_ok() {
                StatusCode::NO_CONTENT
            } else {
                StatusCode::BAD_REQUEST
            };
        }
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_memory_limiter(memory_limiter)
            .with_prom_handler(handler, None, true, true, PromValidationMode::Strict, None)
            .build();
        server
            .build(server.make_app())
            .unwrap()
            .oneshot(
                Request::post(format!("/v1/prometheus/write?db={db}"))
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .header(header::CONTENT_ENCODING, DEFAULT_ENCODING)
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    fn counter(db: &str, version: &str, exemplars: bool) -> u64 {
        if exemplars {
            crate::metrics::PROM_STORE_REMOTE_WRITE_EXEMPLARS
                .with_label_values(&[db, version])
                .get()
        } else {
            crate::metrics::PROM_STORE_REMOTE_WRITE_SAMPLES
                .with_label_values(&[db, version])
                .get()
        }
    }

    /// HTTP and direct core callers (COPY) count successful and partial writes
    /// exactly once; transport wrappers must not duplicate core accounting.
    #[tokio::test]
    async fn v1_exemplar_counters_are_recorded_once() {
        // Counters are process-global, so use an isolated db label and deltas.
        let db = format!("once-{}", std::process::id());
        for (through_http, fail_exemplars, samples, exemplars) in [
            (true, false, 10, 2),
            (true, true, 3, 1),
            (false, false, 10, 2),
            (false, true, 3, 1),
        ] {
            let samples_before = counter(&db, REMOTE_WRITE_V1_VERSION, false);
            let exemplars_before = counter(&db, REMOTE_WRITE_V1_VERSION, true);
            let response = post_v1_exemplars(
                &db,
                Arc::new(RecordingHandler { fail_exemplars }),
                samples,
                exemplars,
                through_http,
            )
            .await;
            assert_eq!(
                response,
                if fail_exemplars {
                    StatusCode::BAD_REQUEST
                } else {
                    StatusCode::NO_CONTENT
                }
            );
            // A failed exemplar write still leaves the successful samples counted.
            assert_eq!(
                counter(&db, REMOTE_WRITE_V1_VERSION, false) - samples_before,
                samples as u64
            );
            assert_eq!(
                counter(&db, REMOTE_WRITE_V1_VERSION, true) - exemplars_before,
                if fail_exemplars { 0 } else { exemplars as u64 }
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use api::prom_store::remote::ReadRequest;
    use api::v1::{Row, RowInsertRequest, Rows};
    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::Request;
    use axum::{Router, middleware, routing};
    use common_catalog::consts::metrics_native_histogram_table_name;
    use common_query::Output;
    use pipeline::GreptimePipelineParams;
    use session::context::{QueryContext, QueryContextRef};
    use tower::ServiceExt;

    use super::*;
    use crate::http::memory_limit::memory_limit_middleware;
    use crate::prom_remote_write::validation::PromValidationMode;
    use crate::query_handler::PromStoreProtocolHandler;

    #[test]
    fn test_remote_write_proto() {
        assert!(matches!(
            remote_write_proto(content_type(
                "application/x-protobuf;proto=io.prometheus.write.v2.Request"
            )),
            RemoteWriteProto::V2
        ));
        assert!(matches!(
            remote_write_proto(content_type(
                "application/x-protobuf; proto=\"io.prometheus.write.v2.Request\""
            )),
            RemoteWriteProto::V2
        ));
        assert!(matches!(
            remote_write_proto(content_type(
                "APPLICATION/X-PROTOBUF;proto=io.prometheus.write.v2.Request"
            )),
            RemoteWriteProto::V2
        ));
        assert!(matches!(
            remote_write_proto(content_type("application/x-protobuf")),
            RemoteWriteProto::V1
        ));
        assert!(matches!(
            remote_write_proto(content_type(
                "application/x-protobuf;proto=prometheus.WriteRequest"
            )),
            RemoteWriteProto::V1
        ));
        assert!(matches!(
            remote_write_proto(content_type(
                "application/x-protobuf;proto=unknown.WriteRequest"
            )),
            RemoteWriteProto::Unsupported(_)
        ));
        assert!(matches!(
            remote_write_proto(content_type(
                "application/json;proto=io.prometheus.write.v2.Request"
            )),
            RemoteWriteProto::Unsupported(_)
        ));
        assert!(matches!(remote_write_proto(None), RemoteWriteProto::V1));
    }

    fn content_type(value: &str) -> Option<TypedHeader<headers::ContentType>> {
        Some(TypedHeader(std::str::FromStr::from_str(value).unwrap()))
    }

    #[test]
    fn test_prepare_remote_write_context_stamps_semantics() {
        let (_, query_ctx, _timer) = prepare_remote_write_context(
            &RemoteWriteQuery::default(),
            QueryContext::with("greptime", "public"),
            REMOTE_WRITE_V2_VERSION,
        );

        assert_eq!(
            query_ctx.extension(SEMANTIC_SIGNAL_TYPE),
            Some(SIGNAL_TYPE_METRIC)
        );
        assert_eq!(
            query_ctx.extension(SEMANTIC_SOURCE),
            Some(SOURCE_PROMETHEUS)
        );
        assert_eq!(
            query_ctx.extension(SEMANTIC_SOURCE_VERSION),
            Some(REMOTE_WRITE_V2_VERSION)
        );
        assert_eq!(
            query_ctx.extension(SEMANTIC_METRIC_METADATA_QUALITY),
            Some(METADATA_QUALITY_INFERRED)
        );
    }

    #[tokio::test]
    async fn test_mixed_v2_preflights_all_then_batches_only_samples() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let handler: PromStoreProtocolHandlerRef = Arc::new(RecordingPromStoreHandler {
            events: events.clone(),
        });
        let batcher = RecordingPromWriteBatcher {
            events: events.clone(),
        };

        let mut batches = vec![
            test_prom_write_batch("sample"),
            test_prom_write_batch("histogram"),
        ];
        // The caller preflights before choosing the bulk path; the batched
        // writer consumes the prepared batches.
        preflight_prometheus_rows(&handler, &mut batches)
            .await
            .unwrap();
        let Ok(outcome) = write_batched_prometheus_v2_rows_with_progress(
            handler,
            Some(&batcher),
            true,
            1,
            batches,
        )
        .await
        else {
            panic!("mixed remote write should succeed")
        };

        assert_eq!(1, outcome.samples_written);
        assert_eq!(1, outcome.histograms_written);
        assert_eq!(
            vec![
                "pre:sample".to_string(),
                "pre:histogram".to_string(),
                "batch:sample".to_string(),
                "direct:histogram".to_string(),
            ],
            *events.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn mixed_v2_existing_companion_keeps_scalar_bulk_dispatch() {
        use crate::batcher::logical_table::PendingRowsSchemaAlterer;
        use api::v1::{ColumnDataType, ColumnSchema, SemanticType, Value, value::ValueData};
        use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
        use common_meta::key::{TableMetadataManager, table_route::TableRouteValue};
        use common_meta::rpc::router::{Region, RegionRoute};
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::{ColumnSchema as Column, Schema};
        use operator::test_util::{
            create_partition_rule_manager, new_test_table_info, prepare_mocked_backend,
        };
        use store_api::metric_engine_consts::{
            LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY,
        };

        use operator::batcher::logical_table::{LogicalTableAlter, LogicalTableCreate};

        struct UnexpectedSchemaAlterer;

        #[async_trait]
        impl PendingRowsSchemaAlterer for UnexpectedSchemaAlterer {
            fn auto_create_enabled(&self, _: &QueryContextRef) -> bool {
                true
            }

            async fn create_tables_if_missing_batch(
                &self,
                _: &str,
                _: &str,
                _: &[LogicalTableCreate],
                _: QueryContextRef,
            ) -> Result<()> {
                unreachable!()
            }

            async fn add_missing_prom_tag_columns_batch(
                &self,
                _: &str,
                _: &str,
                _: &[LogicalTableAlter],
                _: QueryContextRef,
            ) -> Result<()> {
                unreachable!()
            }
        }

        let backend = prepare_mocked_backend().await;
        let partitions = create_partition_rule_manager(backend.clone()).await;
        let catalog = catalog::memory::MemoryCatalogManager::with_default_setup();
        for (id, name, owner) in [
            (10, "phy", None),
            (11, "sample", Some("phy")),
            (
                12,
                "histogram",
                Some(metrics_native_histogram_table_name("phy").as_str()),
            ),
        ] {
            let field = if name == "histogram" {
                Column::new(
                    "greptime_native_histogram",
                    common_query::native_histogram::native_histogram_value_type().clone(),
                    true,
                )
            } else {
                Column::new("greptime_value", ConcreteDataType::float64_datatype(), true)
            };
            let schema = Schema::try_new(vec![
                Column::new(
                    "greptime_timestamp",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                field,
            ])
            .unwrap();
            let mut info = table::test_util::table_info::test_table_info(
                id,
                name,
                "public",
                "greptime",
                Arc::new(schema),
            );
            info.meta.column_ids = vec![0, 1];
            info.meta.engine = METRIC_ENGINE_NAME.into();
            let (key, value) = owner.map_or((PHYSICAL_TABLE_METADATA_KEY, "true"), |owner| {
                (LOGICAL_TABLE_METADATA_KEY, owner)
            });
            info.meta
                .options
                .extra_options
                .insert(key.into(), value.into());
            catalog
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: "greptime".into(),
                    schema: "public".into(),
                    table_name: name.into(),
                    table_id: id,
                    table: table::dist_table::DistTable::table(Arc::new(info)),
                })
                .unwrap();
        }
        TableMetadataManager::new(backend.clone())
            .create_table_metadata(
                new_test_table_info(10, "phy", [0].into_iter()),
                TableRouteValue::physical(vec![RegionRoute {
                    region: Region {
                        id: store_api::storage::RegionId::new(10, 0),
                        ..Default::default()
                    },
                    leader_peer: Some(common_meta::peer::Peer::new(1, "")),
                    ..Default::default()
                }]),
                Default::default(),
            )
            .await
            .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let nodes = Arc::new(common_meta::test_util::MockDatanodeManager::new(
            DatanodeWatcher::new(tx).with_handler(|_, _| Ok(api::region::RegionResponse::new(1))),
        ));
        let dispatcher = Arc::new(operator::write_dispatcher::WriteDispatcher::new(
            nodes.clone(),
            partitions.clone(),
        ));
        let cache = Arc::new(common_meta::cache::new_table_flownode_set_cache(
            "bulk".into(),
            moka::future::CacheBuilder::new(4).build(),
            backend,
        ));
        let batcher = LogicalTablePendingRowsBatcher::try_new(
            partitions,
            nodes,
            dispatcher,
            catalog,
            cache,
            Arc::new(UnexpectedSchemaAlterer),
            common_time::timestamp::TimeUnit::Millisecond,
            std::time::Duration::from_millis(10),
            1,
            1,
            1,
            1,
            1.try_into().unwrap(),
        )
        .unwrap();
        let batch = |name| {
            let (_, requests) = test_prom_write_batch(name);
            let mut ctx = QueryContext::with("greptime", "public");
            ctx.set_extension(PHYSICAL_TABLE_PARAM, "phy");
            (Arc::new(ctx), requests)
        };
        let mut sample = batch("sample");
        sample.1.inserts[0].rows = Some(Rows {
            schema: vec![
                ColumnSchema {
                    column_name: "greptime_timestamp".into(),
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    semantic_type: SemanticType::Timestamp as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "greptime_value".into(),
                    datatype: ColumnDataType::Float64 as i32,
                    semantic_type: SemanticType::Field as i32,
                    ..Default::default()
                },
            ],
            rows: vec![Row {
                values: vec![
                    Value {
                        value_data: Some(ValueData::TimestampMillisecondValue(3000)),
                    },
                    Value {
                        value_data: Some(ValueData::F64Value(1.0)),
                    },
                ],
            }],
        });
        let events = Arc::new(Mutex::new(Vec::new()));
        let handler = Arc::new(RecordingPromStoreHandler {
            events: events.clone(),
        });
        let result = write_prometheus_v2_rows_with_progress(
            handler,
            Some(batcher),
            true,
            vec![sample],
            vec![batch("histogram")],
        )
        .await;
        let output = result.unwrap_or_else(|e| panic!("{:?}", e.error));
        assert_eq!((output.samples_written, output.histograms_written), (1, 1));
        assert_eq!(
            *events.lock().unwrap(),
            ["pre:sample", "pre:histogram", "direct:histogram"]
        );
        let (_, request) = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            request.body,
            Some(api::v1::region::region_request::Body::BulkInsert(_))
        ));
    }

    #[tokio::test]
    async fn mixed_v2_direct_histogram_failure_preserves_samples() {
        let handler = Arc::new(RecordingPromStoreHandler {
            events: Arc::default(),
        });
        let Err(error) = write_prometheus_v2_rows_with_progress(
            handler,
            None,
            true,
            vec![test_prom_write_batch("sample")],
            vec![test_prom_write_batch("failed")],
        )
        .await
        else {
            panic!("expected histogram failure")
        };
        assert_eq!(
            (
                error.samples_written,
                error.histograms_written,
                error.exemplars_written
            ),
            (1, 0, 0)
        );
    }

    #[tokio::test]
    async fn mixed_v2_collision_writes_neither_batch() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let handler = Arc::new(RecordingPromStoreHandler {
            events: events.clone(),
        });
        let Err(failure) = write_prometheus_v2_rows_with_progress(
            handler,
            None,
            true,
            vec![test_prom_write_batch("sample")],
            vec![test_prom_write_batch("collision")],
        )
        .await
        else {
            panic!("expected preflight error")
        };
        assert_eq!(
            (0, 0, 0),
            (
                failure.samples_written,
                failure.histograms_written,
                failure.exemplars_written
            )
        );
        assert_eq!(*events.lock().unwrap(), ["pre:sample", "pre:collision"]);
    }

    fn test_prom_write_batch(table_name: &str) -> PromWriteBatch {
        (
            Arc::new(QueryContext::with("greptime", "public")),
            RowInsertRequests {
                inserts: vec![RowInsertRequest {
                    table_name: table_name.to_string(),
                    rows: Some(Rows {
                        schema: Vec::new(),
                        rows: vec![Row { values: Vec::new() }],
                    }),
                }],
            },
        )
    }

    #[tokio::test]
    async fn test_mixed_write_requires_exemplar_destination_preflight() {
        let handler = Arc::new(RecordingPromStoreHandler {
            events: Default::default(),
        });
        let exemplar = crate::exemplar::Exemplar {
            metric: "exemplar_source".into(),
            series_labels: Default::default(),
            labels: Default::default(),
            timestamp: 1,
            value: 1.0,
        };
        let outcome = exemplar::write(
            handler.clone(),
            None,
            true,
            vec![test_prom_write_batch("sample")],
            vec![],
            [(None, vec![exemplar])].into(),
            QueryContext::arc(),
        )
        .await;

        assert_eq!(outcome.written, [0, 0, 0]);
        assert!(
            matches!(outcome.error, Some(error::Error::NotSupported { feat }) if feat == "exemplar destination preflight")
        );
        let events = handler.events.lock().unwrap();
        assert!(
            events.iter().all(|event| event.starts_with("pre:")),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn test_async_v2_counts_acceptance_without_confirming_storage() {
        let handler: PromStoreProtocolHandlerRef = Arc::new(RecordingPromStoreHandler {
            events: Default::default(),
        });
        let mut batches = vec![
            test_prom_write_batch("queued"),
            test_prom_write_batch("queued"),
        ];
        let mut progress = Vec::new();
        for (ctx, _) in &mut batches {
            let tracker = Arc::new(session::write_progress::WriteProgress::default());
            Arc::get_mut(ctx)
                .unwrap()
                .set_write_progress(tracker.clone());
            progress.push(tracker);
        }
        preflight_prometheus_rows(&handler, &mut batches)
            .await
            .unwrap();
        let Ok(outcome) =
            write_batched_prometheus_v2_rows_with_progress(handler, None, true, 1, batches).await
        else {
            panic!("queued writes should be accepted")
        };
        assert!(outcome.accepted);
        assert_eq!(outcome.samples_written, 1);
        assert_eq!(outcome.histograms_written, 1);
        assert!(progress.iter().all(|tracker| tracker.written() == 0));
    }

    fn record_write_event(events: &Mutex<Vec<String>>, phase: &str, request: &RowInsertRequests) {
        events.lock().unwrap().push(format!(
            "{phase}:{}",
            request.inserts.first().unwrap().table_name
        ));
    }

    #[tokio::test]
    async fn test_failed_request_waits_for_earlier_queued_writes() {
        struct DelayedBatcher(
            Mutex<
                Option<(
                    Arc<session::write_progress::WriteProgress>,
                    session::write_progress::PendingWrite,
                )>,
            >,
        );
        #[async_trait]
        impl PromWriteBatcher for DelayedBatcher {
            async fn submit(
                &self,
                request: RowInsertRequests,
                ctx: QueryContextRef,
            ) -> Result<u64> {
                let progress = ctx.write_progress().unwrap().clone();
                let pending = progress.start();
                progress.mark_accepted();
                *self.0.lock().unwrap() = Some((progress, pending));
                Ok(prom_write_row_count(&request))
            }
        }
        let handler: PromStoreProtocolHandlerRef = Arc::new(RecordingPromStoreHandler {
            events: Default::default(),
        });
        let batcher = DelayedBatcher(Mutex::new(None));
        let mut batches = vec![
            test_prom_write_batch("queued"),
            test_prom_write_batch("partial"),
        ];
        preflight_prometheus_rows(&handler, &mut batches)
            .await
            .unwrap();
        let write = write_batched_prometheus_v2_rows_with_progress(
            handler,
            Some(&batcher),
            true,
            1,
            batches,
        );
        tokio::pin!(write);
        assert!(futures::poll!(write.as_mut()).is_pending());
        let (progress, pending) = batcher.0.lock().unwrap().take().unwrap();
        progress.add_written(1);
        drop(pending);
        let Err(error) = write.await else {
            panic!("the second batch must fail")
        };
        assert_eq!(error.samples_written, 1);
        assert_eq!(error.histograms_written, 1);
    }

    struct RecordingPromWriteBatcher {
        events: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl PromWriteBatcher for RecordingPromWriteBatcher {
        async fn submit(&self, requests: RowInsertRequests, ctx: QueryContextRef) -> Result<u64> {
            assert_eq!(ctx.write_rows_to_admit("greptime", "public", 1), 0);
            record_write_event(&self.events, "batch", &requests);
            Ok(prom_write_row_count(&requests))
        }
    }

    struct RecordingPromStoreHandler {
        events: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl PromStoreProtocolHandler for RecordingPromStoreHandler {
        async fn pre_write(&self, request: &RowInsertRequests, ctx: QueryContextRef) -> Result<()> {
            record_write_event(&self.events, "pre", request);
            if request.inserts[0].table_name == "collision" {
                return InternalSnafu {
                    err_msg: format!(
                        "{} is not a physical metric table",
                        common_catalog::consts::metrics_native_histogram_table_name(
                            ctx.extension(PHYSICAL_TABLE_PARAM)
                                .unwrap_or(GREPTIME_PHYSICAL_TABLE)
                        )
                    ),
                }
                .fail();
            }
            Ok(())
        }

        async fn write_exemplars_prepared(
            &self,
            exemplars: operator::insert::ExemplarBatch,
            _: QueryContextRef,
        ) -> Result<Output> {
            self.events.lock().unwrap().push("exemplar".into());
            Ok(Output::new_with_affected_rows(exemplars.len()))
        }

        async fn write_prepared(
            &self,
            request: RowInsertRequests,
            ctx: QueryContextRef,
            _with_metric_engine: bool,
        ) -> Result<Output> {
            assert_eq!(ctx.write_rows_to_admit("greptime", "public", 1), 0);
            record_write_event(&self.events, "direct", &request);
            match request.inserts[0].table_name.as_str() {
                "failed" => {
                    return InternalSnafu {
                        err_msg: "histogram write failed",
                    }
                    .fail();
                }
                "partial" => {
                    ctx.write_progress().unwrap().add_written(1);
                    return Err(InternalSnafu {
                        err_msg: "one region failed",
                    }
                    .build());
                }
                "queued" => ctx.write_progress().unwrap().mark_accepted(),
                _ => {}
            }
            Ok(Output::new_with_affected_rows(
                prom_write_row_count(&request) as usize,
            ))
        }

        async fn write(
            &self,
            _request: RowInsertRequests,
            _ctx: QueryContextRef,
            _with_metric_engine: bool,
        ) -> Result<Output> {
            unreachable!("mixed v2 writes use preflighted execution")
        }

        async fn write_all(
            &self,
            _requests: Vec<(QueryContextRef, RowInsertRequests)>,
            _with_metric_engine: bool,
        ) -> Result<Vec<Result<Output>>> {
            unreachable!("mixed v2 writes preserve sample and histogram routing")
        }

        async fn read(
            &self,
            _request: ReadRequest,
            _ctx: QueryContextRef,
        ) -> Result<PromStoreResponse> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn test_remote_write_v2_reports_confirmed_partial_and_queued_writes() {
        for (name, expected_status, expected_count) in [
            ("confirmed", StatusCode::NO_CONTENT, "2"),
            ("partial", StatusCode::INTERNAL_SERVER_ERROR, "1"),
            ("queued", StatusCode::ACCEPTED, "2"),
        ] {
            let mut request =
                crate::prom_remote_write::v2::test_util::request_with_labels_and_samples(
                    vec![("__name__", name)],
                    vec![api::greptime_proto::io::prometheus::write::v2::Sample::default(); 2],
                );
            request.timeseries[0].exemplars.push(Default::default());
            let body =
                Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
            let mut state = test_state();
            state.prom_store_handler = Arc::new(RecordingPromStoreHandler {
                events: Default::default(),
            });
            let response = remote_write_v2(
                state,
                RemoteWriteQuery::default(),
                QueryContext::with("greptime", "public"),
                pipeline_info(None),
                false,
                body,
                0,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), expected_status);
            assert_eq!(
                response.headers()[REMOTE_WRITE_V2_SAMPLES_WRITTEN_HEADER],
                expected_count
            );
            assert_eq!(
                response.headers()[REMOTE_WRITE_V2_HISTOGRAMS_WRITTEN_HEADER],
                "0"
            );
            assert_eq!(
                response.headers()[REMOTE_WRITE_V2_EXEMPLARS_WRITTEN_HEADER],
                if expected_status.is_success() {
                    "1"
                } else {
                    "0"
                }
            );
        }
    }

    struct ExemplarMemoryHandler {
        limiter: ServerMemoryLimiter,
        progress: Mutex<Option<Arc<session::write_progress::WriteProgress>>>,
    }

    #[async_trait]
    impl PromStoreProtocolHandler for ExemplarMemoryHandler {
        async fn pre_write(&self, _: &RowInsertRequests, _: QueryContextRef) -> Result<()> {
            unreachable!()
        }

        async fn pre_write_exemplars(
            &self,
            exemplars: &operator::insert::ExemplarBatch,
            _: QueryContextRef,
        ) -> Result<()> {
            let estimated =
                crate::exemplar::estimated_row_bytes(std::iter::once(exemplars.exemplars()))
                    .unwrap();
            assert!(self.limiter.used_bytes() >= estimated as u64);
            Ok(())
        }

        async fn write_exemplars_prepared(
            &self,
            exemplars: operator::insert::ExemplarBatch,
            ctx: QueryContextRef,
        ) -> Result<Output> {
            *self.progress.lock().unwrap() = Some(ctx.write_progress().unwrap().clone());
            Ok(Output::new_with_affected_rows(exemplars.len()))
        }

        async fn write_prepared(
            &self,
            _: RowInsertRequests,
            _: QueryContextRef,
            _: bool,
        ) -> Result<Output> {
            unreachable!()
        }

        async fn write(&self, _: RowInsertRequests, _: QueryContextRef, _: bool) -> Result<Output> {
            unreachable!()
        }

        async fn write_all(&self, _: Vec<PromWriteBatch>, _: bool) -> Result<Vec<Result<Output>>> {
            unreachable!()
        }

        async fn read(&self, _: ReadRequest, _: QueryContextRef) -> Result<PromStoreResponse> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn test_v1_exemplar_shared_series_expansion_is_charged() {
        use api::prom_store::remote;

        use crate::http::{HttpOptions, HttpServerBuilder};

        for large_field in ["__name__", "host"] {
            for count in [128, 1] {
                let request = remote::WriteRequest {
                    timeseries: vec![remote::TimeSeries {
                        labels: ["__name__", "host"]
                            .into_iter()
                            .map(|name| remote::Label {
                                name: name.into(),
                                value: if name == large_field {
                                    "x".repeat(64 * 1024)
                                } else {
                                    "metric".into()
                                },
                            })
                            .collect(),
                        exemplars: vec![remote::Exemplar::default(); count],
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let limiter = ServerMemoryLimiter::new(1024 * 1024, OnExhaustedPolicy::Fail);
                let handler = Arc::new(ExemplarMemoryHandler {
                    limiter: limiter.clone(),
                    progress: Mutex::new(None),
                });
                let server = HttpServerBuilder::new(HttpOptions::default())
                    .with_memory_limiter(limiter.clone())
                    .with_prom_handler(
                        handler.clone(),
                        None,
                        true,
                        true,
                        PromValidationMode::Strict,
                        None,
                    )
                    .build();
                let response = server
                    .build(server.make_app())
                    .unwrap()
                    .oneshot(
                        Request::post("/v1/prometheus/write")
                            .header(header::CONTENT_TYPE, "application/x-protobuf")
                            .header(header::CONTENT_ENCODING, DEFAULT_ENCODING)
                            .body(Body::from(
                                crate::prom_store::snappy_compress(&request.encode_to_vec())
                                    .unwrap(),
                            ))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let progress = handler.progress.lock().unwrap().take();
                if count == 1 {
                    assert_eq!(response.status(), StatusCode::NO_CONTENT);
                    assert!(progress.is_some());
                    assert!(limiter.used_bytes() >= 64 * 1024);
                } else {
                    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
                    assert!(progress.is_none());
                }
                drop(progress);
                assert_eq!(limiter.used_bytes(), 0);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_exemplar_v1_concurrent_body_reservations() {
        use api::prom_store::remote;

        use crate::http::{HttpOptions, HttpServerBuilder};

        let wire = remote::WriteRequest {
            timeseries: vec![remote::TimeSeries {
                labels: vec![
                    remote::Label {
                        name: "__name__".into(),
                        value: "metric".into(),
                    },
                    remote::Label {
                        name: "job".into(),
                        value: "api".into(),
                    },
                ],
                exemplars: vec![remote::Exemplar::default()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let body = Bytes::from(crate::prom_store::snappy_compress(&wire).unwrap());
        let body_length = body.len();
        let request = |body: Body| {
            Request::post("/v1/prometheus/write")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .header(header::CONTENT_ENCODING, DEFAULT_ENCODING)
                .header(header::CONTENT_LENGTH, body_length)
                .body(body)
                .unwrap()
        };

        for policy in [OnExhaustedPolicy::default(), OnExhaustedPolicy::Fail] {
            // Each request fits alone: 1 KiB for its body and 5 KiB for exemplar rows.
            let limiter = ServerMemoryLimiter::new(6 * 1024, policy);
            let handler = Arc::new(ExemplarMemoryHandler {
                limiter: limiter.clone(),
                progress: Mutex::new(None),
            });
            let server = HttpServerBuilder::new(HttpOptions::default())
                .with_memory_limiter(limiter.clone())
                .with_prom_handler(
                    handler.clone(),
                    None,
                    true,
                    true,
                    PromValidationMode::Strict,
                    None,
                )
                .build();
            let app = server.build(server.make_app()).unwrap();
            let single = app
                .clone()
                .oneshot(request(Body::from(body.clone())))
                .await
                .unwrap();
            assert_eq!(single.status(), StatusCode::NO_CONTENT);
            drop(handler.progress.lock().unwrap().take());
            assert_eq!(limiter.used_bytes(), 0);

            let (send_body, receive_body) = tokio::sync::oneshot::channel();
            let delayed_body = body.clone();
            let mut second = Box::pin(app.clone().oneshot(request(Body::from_stream(
                futures::stream::once(async move {
                    receive_body.await.unwrap();
                    Ok::<_, std::io::Error>(delayed_body)
                }),
            ))));
            assert!(futures::poll!(second.as_mut()).is_pending());
            assert_eq!(limiter.used_bytes(), 1024);

            let started = tokio::time::Instant::now();
            let mut first = Box::pin(app.clone().oneshot(request(Body::from(body.clone()))));
            let first_poll = futures::poll!(first.as_mut());
            assert!(handler.progress.lock().unwrap().is_none());
            send_body.send(()).unwrap();
            let (first, second) = match first_poll {
                std::task::Poll::Ready(first) => (first, second.await),
                std::task::Poll::Pending => futures::join!(first, second),
            };
            assert_eq!(
                first.unwrap().status(),
                match policy {
                    OnExhaustedPolicy::Wait { .. } => StatusCode::INTERNAL_SERVER_ERROR,
                    OnExhaustedPolicy::Fail => StatusCode::TOO_MANY_REQUESTS,
                }
            );
            assert_eq!(second.unwrap().status(), StatusCode::NO_CONTENT);
            assert_eq!(started.elapsed(), Duration::ZERO);
            assert!(handler.progress.lock().unwrap().take().is_some());
            assert_eq!(limiter.used_bytes(), 0);

            let retry = app
                .oneshot(request(Body::from(body.clone())))
                .await
                .unwrap();
            assert_eq!(retry.status(), StatusCode::NO_CONTENT);
            assert!(handler.progress.lock().unwrap().take().is_some());
            assert_eq!(limiter.used_bytes(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_exemplar_row_memory_is_charged_and_retained() {
        use api::greptime_proto::io::prometheus::write::v2;
        use api::prom_store::remote;

        use crate::http::{HttpOptions, HttpServerBuilder};

        for (version, holds_body) in [(1, false), (1, true), (2, true)] {
            for policy in [OnExhaustedPolicy::Fail, OnExhaustedPolicy::default()] {
                for (distinct_tags, contended, expire) in [
                    (true, false, false),
                    (false, false, false),
                    (false, true, false),
                    (false, true, true),
                ] {
                    let mut v1 = remote::WriteRequest::default();
                    let mut v2 = v2::Request {
                        symbols: vec![String::new()],
                        timeseries: vec![],
                    };
                    for index in 0..1024 {
                        let labels = vec![
                            remote::Label {
                                name: "__name__".into(),
                                value: format!("metric_{index}"),
                            },
                            remote::Label {
                                name: format!("tag_{}", if distinct_tags { index } else { 0 }),
                                value: "value".into(),
                            },
                        ];
                        let mut labels_refs = Vec::new();
                        for label in &labels {
                            labels_refs
                                .extend([v2.symbols.len() as u32, v2.symbols.len() as u32 + 1]);
                            v2.symbols.extend([label.name.clone(), label.value.clone()]);
                        }
                        v1.timeseries.push(remote::TimeSeries {
                            labels,
                            samples: if expire {
                                vec![remote::Sample::default()]
                            } else {
                                vec![]
                            },
                            exemplars: vec![remote::Exemplar::default()],
                            ..Default::default()
                        });
                        v2.timeseries.push(v2::TimeSeries {
                            labels_refs,
                            samples: if expire {
                                vec![v2::Sample::default()]
                            } else {
                                vec![]
                            },
                            exemplars: vec![v2::Exemplar::default()],
                            ..Default::default()
                        });
                    }
                    let (content_type, wire) = if version == 1 {
                        ("application/x-protobuf", v1.encode_to_vec())
                    } else {
                        (
                            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                            v2.encode_to_vec(),
                        )
                    };
                    let limiter = ServerMemoryLimiter::new(16 * 1024 * 1024, policy);
                    let mut occupied = contended
                        .then(|| limiter.try_acquire(16 * 1024 * 1024 - 256 * 1024).unwrap());
                    let handler = Arc::new(ExemplarMemoryHandler {
                        limiter: limiter.clone(),
                        progress: Mutex::new(None),
                    });
                    let server = HttpServerBuilder::new(HttpOptions::default())
                        .with_memory_limiter(limiter.clone())
                        .with_prom_handler(
                            handler.clone(),
                            None,
                            true,
                            true,
                            PromValidationMode::Strict,
                            None,
                        )
                        .build();
                    let app = if holds_body {
                        server.build(server.make_app()).unwrap()
                    } else {
                        // Exercise waiting without transport-owned permits.
                        server
                            .make_app()
                            .layer(Extension(QueryContext::with("greptime", "public")))
                    };
                    let response = app.oneshot(
                        Request::post("/v1/prometheus/write")
                            .header(header::CONTENT_TYPE, content_type)
                            .header(header::CONTENT_ENCODING, DEFAULT_ENCODING)
                            .body(Body::from(
                                crate::prom_store::snappy_compress(&wire).unwrap(),
                            ))
                            .unwrap(),
                    );
                    let started = tokio::time::Instant::now();
                    tokio::pin!(response);
                    let fail_fast = version == 1
                        && holds_body
                        && contended
                        && matches!(policy, OnExhaustedPolicy::Wait { .. });
                    if contended && matches!(policy, OnExhaustedPolicy::Wait { .. }) && !fail_fast {
                        assert!(futures::poll!(response.as_mut()).is_pending());
                        if !expire {
                            drop(occupied.take());
                        }
                    }
                    let response = response.await.unwrap();
                    let timed_out =
                        expire && matches!(policy, OnExhaustedPolicy::Wait { .. }) && !fail_fast;
                    let rejected = timed_out
                        || fail_fast
                        || (contended && matches!(policy, OnExhaustedPolicy::Fail));
                    assert_eq!(
                        response.status(),
                        if timed_out || fail_fast {
                            StatusCode::INTERNAL_SERVER_ERROR
                        } else if rejected {
                            StatusCode::TOO_MANY_REQUESTS
                        } else {
                            StatusCode::NO_CONTENT
                        },
                        "version={version}, holds_body={holds_body}, distinct={distinct_tags}, contended={contended}, expire={expire}, policy={policy:?}"
                    );
                    if let OnExhaustedPolicy::Wait { timeout } = policy
                        && timed_out
                    {
                        assert_eq!(started.elapsed(), timeout);
                    } else {
                        assert_eq!(started.elapsed(), Duration::ZERO);
                    }
                    let progress = handler.progress.lock().unwrap().take();
                    if !rejected {
                        assert!(progress.is_some());
                        assert!(limiter.used_bytes() > 0);
                        if version == 2 {
                            assert_eq!(
                                response.headers()[REMOTE_WRITE_V2_EXEMPLARS_WRITTEN_HEADER],
                                "1024"
                            );
                        }
                    } else {
                        assert!(progress.is_none());
                    }
                    drop(progress);
                    assert_eq!(
                        limiter.used_bytes(),
                        occupied.as_ref().map_or(0, |guard| guard.granted_bytes())
                    );
                    drop(occupied);
                    assert_eq!(limiter.used_bytes(), 0);
                }
            }
        }

        // Verify linear row/tag charging still rejects requests exceeding a small quota.
        let mut small_req = remote::WriteRequest::default();
        for index in 0..1024 {
            small_req.timeseries.push(remote::TimeSeries {
                labels: vec![
                    remote::Label {
                        name: "__name__".into(),
                        value: format!("metric_{index}"),
                    },
                    remote::Label {
                        name: format!("tag_{index}"),
                        value: "value".into(),
                    },
                ],
                exemplars: vec![remote::Exemplar::default()],
                ..Default::default()
            });
        }
        let limiter = ServerMemoryLimiter::new(512 * 1024, OnExhaustedPolicy::Fail);
        let handler = Arc::new(ExemplarMemoryHandler {
            limiter: limiter.clone(),
            progress: Mutex::new(None),
        });
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_memory_limiter(limiter.clone())
            .with_prom_handler(
                handler.clone(),
                None,
                true,
                true,
                PromValidationMode::Strict,
                None,
            )
            .build();
        let response = server
            .build(server.make_app())
            .unwrap()
            .oneshot(
                Request::post("/v1/prometheus/write")
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .header(header::CONTENT_ENCODING, DEFAULT_ENCODING)
                    .body(Body::from(
                        crate::prom_store::snappy_compress(&small_req.encode_to_vec()).unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(handler.progress.lock().unwrap().is_none());
        assert_eq!(limiter.used_bytes(), 0);
    }

    fn memory_limited_prom_write_app(
        limiter: ServerMemoryLimiter,
        store_exemplars: bool,
    ) -> Router {
        let mut state = test_state();
        state.store_exemplars = store_exemplars;
        state.memory_limiter = limiter.clone();
        Router::new()
            .route("/write", routing::post(remote_write))
            .with_state(state)
            .layer(Extension(QueryContext::with("greptime", "public")))
            .layer(middleware::from_fn_with_state(
                limiter,
                memory_limit_middleware,
            ))
    }

    #[tokio::test(start_paused = true)]
    async fn test_exemplar_v1_reservation_accounts_for_chunked_body() {
        use api::prom_store::remote;

        let wire = remote::WriteRequest {
            timeseries: vec![remote::TimeSeries {
                labels: vec![
                    remote::Label {
                        name: "__name__".into(),
                        value: "metric".into(),
                    },
                    remote::Label {
                        name: "job".into(),
                        value: "api".into(),
                    },
                ],
                exemplars: vec![remote::Exemplar::default()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let body = crate::prom_store::snappy_compress(&wire).unwrap();
        // Each frame retains a 1 KiB body permit. The rows fit alone, but not alongside both.
        let frames = body
            .chunks(body.len().div_ceil(2))
            .map(Bytes::copy_from_slice)
            .collect::<Vec<_>>();
        assert_eq!(frames.len(), 2);
        let limiter = ServerMemoryLimiter::new(5 * 1024, OnExhaustedPolicy::default());
        let started = tokio::time::Instant::now();
        let response = memory_limited_prom_write_app(limiter.clone(), true)
            .oneshot(
                Request::post("/write")
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .header(header::CONTENT_ENCODING, DEFAULT_ENCODING)
                    .body(Body::from_stream(futures::stream::iter(
                        frames.into_iter().map(Ok::<_, std::io::Error>),
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(limiter.used_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_remote_write_v2_accounts_for_body_when_rejecting_or_waiting() {
        let wire = api::greptime_proto::io::prometheus::write::v2::Request {
            symbols: vec![
                String::new(),
                format!("{:?}", (0..2048).collect::<Vec<_>>()),
            ],
            timeseries: Vec::new(),
        }
        .encode_to_vec();
        let decoded_bytes = wire.len().div_ceil(1024) * 1024;

        for encoding in [DEFAULT_ENCODING, VM_ENCODING] {
            let body = Bytes::from(if encoding == DEFAULT_ENCODING {
                crate::prom_store::snappy_compress(&wire).unwrap()
            } else {
                zstd::stream::encode_all(wire.as_slice(), 3).unwrap()
            });
            for chunked in [false, true] {
                // Small frames make their rounded permits exceed the rounded total body length.
                let chunk_size = if chunked { 513 } else { body.len() };
                let frames = body
                    .chunks(chunk_size)
                    .map(Bytes::copy_from_slice)
                    .collect::<Vec<_>>();
                let body_reserved: usize =
                    frames.iter().map(|f| f.len().div_ceil(1024) * 1024).sum();
                if chunked {
                    assert!(body_reserved > body.len().div_ceil(1024) * 1024);
                }
                // Reject during decompression or scratch allocation; otherwise wait for contention.
                for decoder_quota in [decoded_bytes - 1024, decoded_bytes, decoded_bytes + 1024] {
                    let limit = (body_reserved + decoder_quota) as u64;
                    let limiter = ServerMemoryLimiter::new(limit, OnExhaustedPolicy::default());
                    let fits = decoder_quota > decoded_bytes;
                    let occupied = fits.then(|| limiter.try_acquire(1024).unwrap());
                    let app = memory_limited_prom_write_app(limiter.clone(), false);
                    let mut request = Request::builder()
                        .uri("/write")
                        .method("POST")
                        .header(
                            header::CONTENT_TYPE,
                            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                        )
                        .header(header::CONTENT_ENCODING, encoding);
                    let request_body = if chunked {
                        Body::from_stream(futures::stream::iter(
                            frames.clone().into_iter().map(Ok::<_, std::io::Error>),
                        ))
                    } else {
                        request = request.header(header::CONTENT_LENGTH, body.len().to_string());
                        Body::from(body.clone())
                    };
                    let started = tokio::time::Instant::now();
                    let response = app.oneshot(request.body(request_body).unwrap());
                    tokio::pin!(response);
                    if let Some(occupied) = occupied {
                        assert!(futures::poll!(response.as_mut()).is_pending());
                        // A failed attempt releases decoder permits, retaining only the HTTP body.
                        assert_eq!(limiter.used_bytes(), body_reserved as u64 + 1024);
                        drop(occupied);
                    }
                    let response = response.await.unwrap();
                    assert_eq!(
                        response.status(),
                        if fits {
                            StatusCode::NO_CONTENT
                        } else {
                            StatusCode::TOO_MANY_REQUESTS
                        },
                        "encoding={encoding}, chunked={chunked}, decoder_quota={decoder_quota}"
                    );
                    assert_eq!(started.elapsed(), Duration::ZERO);
                    assert_eq!(
                        response.headers()[REMOTE_WRITE_V2_SAMPLES_WRITTEN_HEADER],
                        "0"
                    );
                    assert_eq!(limiter.used_bytes(), 0);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_remote_write_v2_ignores_pipeline() {
        use api::greptime_proto::io::prometheus::write::v2;

        if crate::metrics::isolate_process_global_counter_test(
            module_path!(),
            "test_remote_write_v2_ignores_pipeline",
        ) {
            return;
        }

        let empty = v2::Request {
            symbols: vec![String::new()],
            timeseries: Vec::new(),
        };
        let empty_body =
            Bytes::from(crate::prom_store::snappy_compress(&empty.encode_to_vec()).unwrap());
        let response = remote_write_v2(
            test_state(),
            RemoteWriteQuery::default(),
            QueryContext::with("greptime", "public"),
            pipeline_info(Some("pipeline")),
            false,
            empty_body,
            0,
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            response.headers()[REMOTE_WRITE_V2_SAMPLES_WRITTEN_HEADER],
            "0"
        );

        let mixed = v2::Request {
            symbols: vec![
                String::new(),
                "__name__".into(),
                "sample_metric".into(),
                "hist_metric".into(),
            ],
            timeseries: vec![
                v2::TimeSeries {
                    labels_refs: vec![1, 2],
                    samples: vec![
                        v2::Sample {
                            value: 1.0,
                            timestamp: 1000,
                            start_timestamp: 0,
                        },
                        v2::Sample {
                            value: 2.0,
                            timestamp: 2000,
                            start_timestamp: 0,
                        },
                    ],
                    exemplars: vec![v2::Exemplar {
                        value: 1.5,
                        timestamp: 1000,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                v2::TimeSeries {
                    labels_refs: vec![1, 3],
                    histograms: vec![v2::Histogram {
                        timestamp: 1000,
                        sum: 1.0,
                        ..Default::default()
                    }],
                    exemplars: vec![
                        v2::Exemplar {
                            value: 0.5,
                            timestamp: 1000,
                            ..Default::default()
                        },
                        v2::Exemplar {
                            value: 0.75,
                            timestamp: 2000,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
            ],
        };
        let exemplar_only = v2::Request {
            symbols: vec![String::new(), "__name__".into(), "sample_metric".into()],
            timeseries: vec![v2::TimeSeries {
                labels_refs: vec![1, 2],
                exemplars: vec![
                    v2::Exemplar {
                        value: 0.25,
                        timestamp: 1000,
                        ..Default::default()
                    },
                    v2::Exemplar {
                        value: 0.5,
                        timestamp: 2000,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
        };
        let mixed_body =
            Bytes::from(crate::prom_store::snappy_compress(&mixed.encode_to_vec()).unwrap());
        let exemplar_only_body = Bytes::from(
            crate::prom_store::snappy_compress(&exemplar_only.encode_to_vec()).unwrap(),
        );

        let db = "v2_disabled_response_shapes";
        let dropped = crate::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["prometheus_v2"]);
        let written_exemplars = crate::metrics::PROM_STORE_REMOTE_WRITE_EXEMPLARS
            .with_label_values(&[db, REMOTE_WRITE_V2_VERSION]);
        let state = |store_exemplars| PromStoreState {
            prom_store_handler: Arc::new(super::exemplar_accounting_tests::RecordingHandler {
                fail_exemplars: false,
            }),
            pipeline_handler: None,
            prom_store_with_metric_engine: true,
            store_exemplars,
            prom_validation_mode: PromValidationMode::Strict,
            pending_rows_batcher: None,
            memory_limiter: ServerMemoryLimiter::default(),
        };

        let Ok(result) = ingest_remote_write_v2(
            &state(false),
            db,
            false,
            false,
            QueryContext::with("greptime", "public"),
            mixed_body.clone(),
            0,
        )
        .await
        else {
            panic!("mixed batch should succeed")
        };
        assert_eq!(result.written, [2, 1, 0]);
        assert_eq!(result.discarded_exemplars, 3);

        for (body, store_exemplars, pipeline, status, headers, expected_dropped) in [
            // Disabled storage mixed batch -> 204 with actual sample/histogram counts and acknowledged discards.
            (
                &mixed_body,
                false,
                None,
                StatusCode::NO_CONTENT,
                ["2", "1", "3"],
                3,
            ),
            // Disabled storage mixed batch + pipeline -> 204, pipeline ignored, exemplars dropped.
            (
                &mixed_body,
                false,
                Some("pipeline"),
                StatusCode::NO_CONTENT,
                ["2", "1", "3"],
                3,
            ),
            // Enabled storage mixed batch + pipeline -> 400 rejecting pipelines with exemplars.
            (
                &mixed_body,
                true,
                Some("pipeline"),
                StatusCode::BAD_REQUEST,
                ["0", "0", "0"],
                0,
            ),
            (
                &exemplar_only_body,
                true,
                None,
                StatusCode::NO_CONTENT,
                ["0", "0", "2"],
                0,
            ),
            // Disabled storage exemplar-only batch -> 204 acknowledging both discards.
            (
                &exemplar_only_body,
                false,
                None,
                StatusCode::NO_CONTENT,
                ["0", "0", "2"],
                2,
            ),
        ] {
            let before_dropped = dropped.get();
            let before_written = written_exemplars.get();
            let response = remote_write_v2(
                state(store_exemplars),
                RemoteWriteQuery {
                    db: Some(db.into()),
                    ..Default::default()
                },
                QueryContext::with("greptime", "public"),
                pipeline_info(pipeline),
                false,
                body.clone(),
                0,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), status);
            assert_eq!(
                response.headers()[REMOTE_WRITE_V2_SAMPLES_WRITTEN_HEADER],
                headers[0]
            );
            assert_eq!(
                response.headers()[REMOTE_WRITE_V2_HISTOGRAMS_WRITTEN_HEADER],
                headers[1]
            );
            assert_eq!(
                response.headers()[REMOTE_WRITE_V2_EXEMPLARS_WRITTEN_HEADER],
                headers[2]
            );
            assert_eq!(dropped.get() - before_dropped, expected_dropped);
            if !store_exemplars {
                assert_eq!(written_exemplars.get() - before_written, 0);
            }
        }
    }

    #[tokio::test]
    async fn test_experimental_narthex_requires_metric_engine() {
        const V1: &str = "application/x-protobuf";
        const V2: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";
        // `test_state` disables the metric engine. Content negotiation still
        // runs first, and a v2 rejection carries the written-count headers.
        for (content_type, encoding, status, v2_headers) in [
            (V1, DEFAULT_ENCODING, http::StatusCode::BAD_REQUEST, false),
            (V2, DEFAULT_ENCODING, http::StatusCode::BAD_REQUEST, true),
            (V2, "gzip", http::StatusCode::UNSUPPORTED_MEDIA_TYPE, false),
            (
                "application/json",
                DEFAULT_ENCODING,
                http::StatusCode::UNSUPPORTED_MEDIA_TYPE,
                false,
            ),
        ] {
            let app = memory_limited_prom_write_app(ServerMemoryLimiter::default(), false);
            let response = app
                .oneshot(
                    Request::builder()
                        .uri("/write?experimental_narthex=true")
                        .method("POST")
                        .header(header::CONTENT_TYPE, content_type)
                        .header(header::CONTENT_ENCODING, encoding)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), status, "{content_type} {encoding}");
            for header in [
                REMOTE_WRITE_V2_SAMPLES_WRITTEN_HEADER,
                REMOTE_WRITE_V2_HISTOGRAMS_WRITTEN_HEADER,
                REMOTE_WRITE_V2_EXEMPLARS_WRITTEN_HEADER,
            ] {
                let value = response.headers().get(header).map(|v| v.to_str().unwrap());
                assert_eq!(value, v2_headers.then_some("0"), "{content_type} {header}");
            }
        }
    }

    fn test_state() -> PromStoreState {
        PromStoreState {
            prom_store_handler: Arc::new(NoopPromStoreHandler),
            pipeline_handler: None,
            prom_store_with_metric_engine: false,
            store_exemplars: false,
            prom_validation_mode: PromValidationMode::Strict,
            pending_rows_batcher: None,
            memory_limiter: ServerMemoryLimiter::default(),
        }
    }

    fn pipeline_info(pipeline_name: Option<&str>) -> PipelineInfo {
        PipelineInfo {
            pipeline_name: pipeline_name.map(ToString::to_string),
            pipeline_version: None,
            pipeline_params: GreptimePipelineParams::default(),
        }
    }

    struct NoopPromStoreHandler;

    #[async_trait]
    impl PromStoreProtocolHandler for NoopPromStoreHandler {
        async fn pre_write(
            &self,
            _request: &RowInsertRequests,
            _ctx: QueryContextRef,
        ) -> Result<()> {
            Ok(())
        }

        async fn write_prepared(
            &self,
            _request: RowInsertRequests,
            _ctx: QueryContextRef,
            _with_metric_engine: bool,
        ) -> Result<Output> {
            unreachable!("empty remote write v2 request should not write")
        }

        async fn write(
            &self,
            _request: RowInsertRequests,
            _ctx: QueryContextRef,
            _with_metric_engine: bool,
        ) -> Result<Output> {
            unreachable!("empty remote write v2 request should not write")
        }

        async fn write_all(
            &self,
            requests: Vec<(QueryContextRef, RowInsertRequests)>,
            _with_metric_engine: bool,
        ) -> Result<Vec<Result<Output>>> {
            assert!(requests.is_empty());
            Ok(Vec::new())
        }

        async fn read(
            &self,
            _request: ReadRequest,
            _ctx: QueryContextRef,
        ) -> Result<PromStoreResponse> {
            unimplemented!()
        }
    }
}
