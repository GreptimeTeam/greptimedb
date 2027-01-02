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
use std::net::SocketAddr;
use std::string::FromUtf8Error;
use std::sync::Arc;

use axum::http::{HeaderValue, StatusCode as HttpStatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Json, http};
use base64::DecodeError;
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_error::{GREPTIME_DB_HEADER_ERROR_RETRY_HINT, define_into_tonic_status};
use common_macro::stack_trace_debug;
use common_telemetry::{error, warn};
use datafusion::error::DataFusionError;
use datatypes::prelude::ConcreteDataType;
use headers::ContentType;
use http::header::InvalidHeaderValue;
use query::parser::PromQuery;
use serde_json::json;
use snafu::{Location, Snafu};

#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("Failed to bind address: {}", addr))]
    AddressBind {
        addr: SocketAddr,
        #[snafu(source)]
        error: std::io::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Arrow error"))]
    Arrow {
        #[snafu(source)]
        error: arrow_schema::ArrowError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Internal error: {}", err_msg))]
    Internal { err_msg: String },

    #[snafu(display("Logical table metadata changed during write preparation: {reason}"))]
    LogicalTableChanged { reason: String },

    #[snafu(display("Pending rows batcher channel closed"))]
    BatcherChannelClosed,

    #[snafu(display("Failed to execute logical table DDL batch: {source}"))]
    LogicalTableDdl {
        source: Arc<Error>,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Write rejected"))]
    WriteRejected {
        #[snafu(source)]
        error: meter_core::collect::WriteRejected,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Unsupported data type: {}, reason: {}", data_type, reason))]
    UnsupportedDataType {
        data_type: ConcreteDataType,
        reason: String,
    },

    #[snafu(display("Internal IO error"))]
    InternalIo {
        #[snafu(source)]
        error: std::io::Error,
    },

    #[snafu(display("Tokio IO error: {}", err_msg))]
    TokioIo {
        err_msg: String,
        #[snafu(source)]
        error: std::io::Error,
    },

    #[snafu(display("Failed to collect recordbatch"))]
    CollectRecordbatch {
        #[snafu(implicit)]
        location: Location,
        source: common_recordbatch::error::Error,
    },

    #[snafu(display("Failed to start gRPC server"))]
    StartGrpc {
        #[snafu(source)]
        error: tonic::transport::Error,
    },

    #[snafu(display("Request memory limit exceeded"))]
    MemoryLimitExceeded {
        #[snafu(implicit)]
        location: Location,
        source: common_memory_manager::Error,
    },

    #[snafu(display(
        "Cannot reserve {reserved_bytes} bytes to decode a compressed request, request memory limit is {limit_bytes} bytes"
    ))]
    DecodeReservationTooLarge {
        reserved_bytes: u64,
        limit_bytes: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("{} server is already started", server))]
    AlreadyStarted {
        server: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to bind address {}", addr))]
    TcpBind {
        addr: SocketAddr,
        #[snafu(source)]
        error: std::io::Error,
    },

    #[snafu(display("Failed to execute query"))]
    ExecuteQuery {
        #[snafu(implicit)]
        location: Location,
        source: BoxedError,
    },

    #[snafu(display("Failed to execute plan"))]
    ExecutePlan {
        #[snafu(implicit)]
        location: Location,
        source: BoxedError,
    },

    #[snafu(display("Execute gRPC query error"))]
    ExecuteGrpcQuery {
        #[snafu(implicit)]
        location: Location,
        source: BoxedError,
    },

    #[snafu(display("Execute gRPC request error"))]
    ExecuteGrpcRequest {
        #[snafu(implicit)]
        location: Location,
        source: BoxedError,
    },

    #[snafu(display("Failed to check database validity"))]
    CheckDatabaseValidity {
        #[snafu(implicit)]
        location: Location,
        source: BoxedError,
    },

    #[snafu(display("Failed to describe statement"))]
    DescribeStatement { source: BoxedError },

    #[snafu(display("Pipeline error"))]
    Pipeline {
        #[snafu(source)]
        source: pipeline::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Not supported: {}", feat))]
    NotSupported { feat: String },

    #[snafu(display("Invalid request parameter: {}", reason))]
    InvalidParameter {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid OTLP metric input: {}", reason))]
    InvalidOtlpMetricInput { reason: String },

    #[snafu(display("Unsupported operation: {}", operation))]
    UnsupportedOperation { operation: String },

    #[snafu(display("Invalid query: {}", reason))]
    InvalidQuery {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to parse query"))]
    FailedToParseQuery {
        #[snafu(implicit)]
        location: Location,
        source: sql::error::Error,
    },

    #[snafu(display("Failed to parse InfluxDB line protocol"))]
    InfluxdbLineProtocol {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: influxdb_line_protocol::Error,
    },

    #[snafu(display("Failed to write row"))]
    RowWriter {
        #[snafu(implicit)]
        location: Location,
        source: common_grpc::error::Error,
    },

    #[snafu(display("Failed to convert time precision, name: {}", name))]
    TimePrecision {
        name: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid OpenTSDB Json request"))]
    InvalidOpentsdbJsonRequest {
        #[snafu(source)]
        error: serde_json::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to decode prometheus remote request"))]
    DecodePromRemoteRequest {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: prost::DecodeError,
    },

    #[snafu(display(
        "Failed to decode OTLP request (content-type: {content_type}): {error}. The endpoint only accepts 'application/x-protobuf' format."
    ))]
    DecodeOtlpRequest {
        content_type: String,
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: prost::DecodeError,
    },

    #[snafu(display("Failed to decode Loki request: {error}"))]
    DecodeLokiRequest {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: prost::DecodeError,
    },

    #[snafu(display(
        "Unsupported content type 'application/json'. OTLP endpoint only supports 'application/x-protobuf'. Please configure your OTLP exporter to use protobuf encoding."
    ))]
    UnsupportedJsonContentType {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to decompress snappy prometheus remote request"))]
    DecompressSnappyPromRemoteRequest {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: snap::Error,
    },

    #[snafu(display("Failed to decompress snappy Loki request"))]
    DecompressSnappyLokiRequest {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: snap::Error,
    },

    #[snafu(display("Failed to decompress zstd prometheus remote request"))]
    DecompressZstdPromRemoteRequest {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: std::io::Error,
    },

    #[snafu(display(
        "Decompressed request body is too large: {} bytes exceeds the limit {} bytes",
        size,
        limit
    ))]
    DecompressedBodyTooLarge {
        size: u64,
        limit: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to compress prometheus remote request"))]
    CompressPromRemoteRequest {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: snap::Error,
    },

    #[snafu(display("Invalid prometheus remote request, msg: {}", msg))]
    InvalidPromRemoteRequest {
        msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid prometheus remote read query result, msg: {}", msg))]
    InvalidPromRemoteReadQueryResult {
        msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid Flight ticket"))]
    InvalidFlightTicket {
        #[snafu(source)]
        error: api::DecodeError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Tls is required for {}, plain connection is rejected", server))]
    TlsRequired { server: String },

    #[snafu(display("Failed to get user info"))]
    Auth {
        #[snafu(implicit)]
        location: Location,
        source: auth::error::Error,
    },

    #[snafu(display("Not found http or grpc authorization header"))]
    NotFoundAuthHeader {},

    #[snafu(display("Not found influx http authorization info"))]
    NotFoundInfluxAuth {},

    #[snafu(display("Unsupported http auth scheme, name: {}", name))]
    UnsupportedAuthScheme { name: String },

    #[snafu(display("Invalid visibility ASCII chars"))]
    InvalidAuthHeaderInvisibleASCII {
        #[snafu(source)]
        error: http::header::ToStrError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid utf-8 value"))]
    InvalidAuthHeaderInvalidUtf8Value {
        #[snafu(source)]
        error: FromUtf8Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid http authorization header"))]
    InvalidAuthHeader {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid base64 value"))]
    InvalidBase64Value {
        #[snafu(source)]
        error: DecodeError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid http header value"))]
    InvalidHeaderValue {
        #[snafu(source)]
        error: InvalidHeaderValue,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(transparent)]
    Catalog {
        source: catalog::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Cannot find requested table: {}.{}.{}", catalog, schema, table))]
    TableNotFound {
        catalog: String,
        schema: String,
        table: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[cfg(feature = "mem-prof")]
    #[snafu(display("Failed to dump profile data"))]
    DumpProfileData {
        #[snafu(implicit)]
        location: Location,
        source: common_mem_prof::error::Error,
    },

    #[snafu(display("Prepared statement cache is full, max capacity: {max_capacity}"))]
    PreparedStatementCacheFull {
        max_capacity: usize,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid prepare statement: {}", err_msg))]
    InvalidPrepareStatement {
        err_msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to build HTTP response"))]
    BuildHttpResponse {
        #[snafu(source)]
        error: http::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to parse PromQL: {query:?}"))]
    ParsePromQL {
        query: Box<PromQuery>,
        #[snafu(implicit)]
        location: Location,
        source: query::error::Error,
    },

    #[snafu(display("Failed to parse timestamp: {}", timestamp))]
    ParseTimestamp {
        timestamp: String,
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: query::error::Error,
    },

    #[snafu(display("Failed to infer parameter types"))]
    InferParameterTypes {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: query::error::Error,
    },

    #[snafu(display("{}", reason))]
    UnexpectedResult {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    // this error is used for custom error mapping
    // please do not delete it
    #[snafu(display("Other error"))]
    Other {
        source: BoxedError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to join task"))]
    JoinTask {
        #[snafu(source)]
        error: tokio::task::JoinError,
        #[snafu(implicit)]
        location: Location,
    },

    #[cfg(feature = "pprof")]
    #[snafu(display("Failed to dump pprof data"))]
    DumpPprof { source: common_pprof::error::Error },

    #[cfg(not(windows))]
    #[snafu(display("Failed to update jemalloc metrics"))]
    UpdateJemallocMetrics {
        #[snafu(source)]
        error: tikv_jemalloc_ctl::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("DataFrame operation error"))]
    DataFrame {
        #[snafu(source)]
        error: datafusion::error::DataFusionError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to convert scalar value"))]
    ConvertScalarValue {
        source: datatypes::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Expected type: {:?}, actual: {:?}", expected, actual))]
    PreparedStmtTypeMismatch {
        expected: ConcreteDataType,
        actual: opensrv_mysql::ColumnType,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Column: {}, {} incompatible, expected: {}, actual: {}",
        column_name,
        datatype,
        expected,
        actual
    ))]
    IncompatibleSchema {
        column_name: String,
        datatype: String,
        expected: i32,
        actual: i32,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to convert to json"))]
    ToJson {
        #[snafu(source)]
        error: serde_json::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to parse payload as json"))]
    ParseJson {
        #[snafu(source)]
        error: serde_json::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid Loki labels: {}", msg))]
    InvalidLokiLabels {
        msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid Loki JSON request: {}", msg))]
    InvalidLokiPayload {
        msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Unsupported content type: {:?}", content_type))]
    UnsupportedContentType {
        content_type: ContentType,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to decode url"))]
    UrlDecode {
        #[snafu(source)]
        error: FromUtf8Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to convert Mysql value, error: {}", err_msg))]
    MysqlValueConversion {
        err_msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Timestamp overflow: {}", error))]
    TimestampOverflow {
        error: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Unsupported json data type for tag: {} {}", key, ty))]
    UnsupportedJsonDataTypeForTag {
        key: String,
        ty: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Convert SQL value error"))]
    ConvertSqlValue {
        source: datatypes::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Prepare statement not found: {}", name))]
    PrepareStatementNotFound {
        name: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid elasticsearch input, reason: {}", reason))]
    InvalidElasticsearchInput {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid Jaeger query, reason: {}", reason))]
    InvalidJaegerQuery {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("DataFusion error"))]
    DataFusion {
        #[snafu(source)]
        error: DataFusionError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to handle OTel Arrow request"))]
    HandleOtelArrowRequest {
        #[snafu(source)]
        error: otel_arrow_rust::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Unknown hint: {}", hint))]
    UnknownHint { hint: String },

    #[snafu(display("Query has been cancelled"))]
    Cancelled {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Service suspended"))]
    Suspended {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("DoPut client has {pending} unread responses"))]
    UnreadPutResponses {
        pending: usize,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(transparent)]
    Operator {
        source: operator::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(transparent)]
    GreptimeProto {
        source: api::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(transparent)]
    DataTypes {
        source: datatypes::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(transparent)]
    Partition {
        source: partition::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(transparent)]
    MetricEngine {
        source: mito_codec::batch_modifier::BatchError,
        #[snafu(implicit)]
        location: Location,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        use Error::*;
        match self {
            Internal { .. }
            | BatcherChannelClosed
            | InternalIo { .. }
            | TokioIo { .. }
            | StartGrpc { .. }
            | TcpBind { .. }
            | BuildHttpResponse { .. }
            | Arrow { .. } => StatusCode::Internal,

            AddressBind { .. }
            | AlreadyStarted { .. }
            | InvalidPromRemoteReadQueryResult { .. } => StatusCode::IllegalState,

            UnsupportedDataType { .. } | UnsupportedOperation { .. } => StatusCode::Unsupported,

            #[cfg(not(windows))]
            UpdateJemallocMetrics { .. } => StatusCode::Internal,

            LogicalTableChanged { .. } => StatusCode::RequestOutdated,
            LogicalTableDdl { source, .. } => source.status_code(),
            CollectRecordbatch { source, .. } => source.status_code(),

            ExecuteQuery { source, .. }
            | ExecutePlan { source, .. }
            | ExecuteGrpcQuery { source, .. }
            | ExecuteGrpcRequest { source, .. }
            | CheckDatabaseValidity { source, .. } => source.status_code(),

            Pipeline { source, .. } => source.status_code(),

            NotSupported { .. }
            | InvalidParameter { .. }
            | InvalidOtlpMetricInput { .. }
            | InvalidQuery { .. }
            | InfluxdbLineProtocol { .. }
            | InvalidOpentsdbJsonRequest { .. }
            | DecodePromRemoteRequest { .. }
            | DecodeOtlpRequest { .. }
            | DecodeLokiRequest { .. }
            | UnsupportedJsonContentType { .. }
            | CompressPromRemoteRequest { .. }
            | DecompressSnappyPromRemoteRequest { .. }
            | DecompressSnappyLokiRequest { .. }
            | DecompressZstdPromRemoteRequest { .. }
            | DecompressedBodyTooLarge { .. }
            | InvalidPromRemoteRequest { .. }
            | InvalidFlightTicket { .. }
            | InvalidPrepareStatement { .. }
            | InferParameterTypes { .. }
            | DataFrame { .. }
            | PreparedStmtTypeMismatch { .. }
            | TimePrecision { .. }
            | UrlDecode { .. }
            | IncompatibleSchema { .. }
            | MysqlValueConversion { .. }
            | ParseJson { .. }
            | InvalidLokiLabels { .. }
            | InvalidLokiPayload { .. }
            | UnsupportedContentType { .. }
            | TimestampOverflow { .. }
            | UnsupportedJsonDataTypeForTag { .. }
            | PrepareStatementNotFound { .. }
            | FailedToParseQuery { .. }
            | InvalidElasticsearchInput { .. }
            | InvalidJaegerQuery { .. }
            | ParseTimestamp { .. }
            | UnknownHint { .. } => StatusCode::InvalidArguments,

            Catalog { source, .. } => source.status_code(),
            RowWriter { source, .. } => source.status_code(),
            DataTypes { source, .. } => source.status_code(),

            TlsRequired { .. } => StatusCode::Unknown,
            Auth { source, .. } => source.status_code(),
            DescribeStatement { source } => source.status_code(),

            NotFoundAuthHeader { .. } | NotFoundInfluxAuth { .. } => StatusCode::AuthHeaderNotFound,
            InvalidAuthHeaderInvisibleASCII { .. }
            | UnsupportedAuthScheme { .. }
            | InvalidAuthHeader { .. }
            | InvalidBase64Value { .. }
            | InvalidAuthHeaderInvalidUtf8Value { .. } => StatusCode::InvalidAuthHeader,

            TableNotFound { .. } => StatusCode::TableNotFound,

            #[cfg(feature = "mem-prof")]
            DumpProfileData { source, .. } => source.status_code(),

            InvalidHeaderValue { .. } => StatusCode::InvalidArguments,

            ParsePromQL { source, .. } => source.status_code(),
            Other { source, .. } => source.status_code(),

            UnexpectedResult { .. } => StatusCode::Unexpected,

            JoinTask { error, .. } => {
                if error.is_cancelled() {
                    StatusCode::Cancelled
                } else if error.is_panic() {
                    StatusCode::Unexpected
                } else {
                    StatusCode::Unknown
                }
            }

            #[cfg(feature = "pprof")]
            DumpPprof { source, .. } => source.status_code(),

            ConvertScalarValue { source, .. } => source.status_code(),

            ToJson { .. } => StatusCode::Internal,
            DataFusion { error, .. } => common_query::error::datafusion_status_code::<Self>(
                error,
                Some(StatusCode::Internal),
            ),

            ConvertSqlValue { source, .. } => source.status_code(),

            HandleOtelArrowRequest { .. } => StatusCode::Internal,

            Cancelled { .. } => StatusCode::Cancelled,

            Suspended { .. } => StatusCode::Suspended,

            PreparedStatementCacheFull { .. } => StatusCode::RuntimeResourcesExhausted,
            MemoryLimitExceeded { source, .. } => match source {
                source if source.is_request_too_large() => StatusCode::InvalidArguments,
                common_memory_manager::Error::MemoryAcquireTimeout { .. } => {
                    StatusCode::RuntimeResourcesExhausted
                }
                common_memory_manager::Error::MemorySemaphoreClosed => StatusCode::Unexpected,
                _ => StatusCode::RateLimited,
            },
            WriteRejected { .. } | UnreadPutResponses { .. } | DecodeReservationTooLarge { .. } => {
                StatusCode::RateLimited
            }

            GreptimeProto { source, .. } => source.status_code(),
            Partition { source, .. } => source.status_code(),
            MetricEngine { source, .. } => source.status_code(),
            Operator { source, .. } => source.status_code(),
        }
    }

    fn retry_hint(&self) -> RetryHint {
        use Error::*;
        match self {
            Self::DataFusion { error, .. } => {
                common_query::error::datafusion_retry_hint::<Self>(error)
            }
            ExecuteQuery { source, .. }
            | ExecutePlan { source, .. }
            | ExecuteGrpcQuery { source, .. }
            | ExecuteGrpcRequest { source, .. }
            | CheckDatabaseValidity { source, .. }
            | DescribeStatement { source } => source.retry_hint(),

            LogicalTableDdl { source, .. } => source.retry_hint(),
            Pipeline { source, .. } => source.retry_hint(),
            Catalog { source, .. } => source.retry_hint(),
            RowWriter { source, .. } => source.retry_hint(),
            Auth { source, .. } => source.retry_hint(),

            #[cfg(feature = "mem-prof")]
            DumpProfileData { source, .. } => source.retry_hint(),

            ParsePromQL { source, .. } => source.retry_hint(),
            Other { source, .. } => source.retry_hint(),

            #[cfg(feature = "pprof")]
            DumpPprof { source, .. } => source.retry_hint(),

            ConvertScalarValue { source, .. } => source.retry_hint(),
            ConvertSqlValue { source, .. } => source.retry_hint(),
            GreptimeProto { source, .. } => source.retry_hint(),
            Partition { source, .. } => source.retry_hint(),
            MetricEngine { source, .. } => source.retry_hint(),
            Operator { source, .. } => source.retry_hint(),

            MemoryLimitExceeded { source, .. } => source.retry_hint(),
            CollectRecordbatch { source, .. } => source.retry_hint(),

            WriteRejected { .. } | LogicalTableChanged { .. } => RetryHint::Retryable,

            _ => RetryHint::NonRetryable,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

define_into_tonic_status!(Error);

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::InternalIo { error: e }
    }
}

pub fn log_error_if_necessary(error: &Error) {
    if error.status_code().should_log_error() {
        error!(error; "Failed to handle HTTP request ");
    } else {
        warn!(error; "Failed to handle HTTP request ");
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let error_msg = self.output_msg();
        let status = error_to_http_status(&self);
        let retry_hint = self.retry_hint();

        log_error_if_necessary(&self);

        let body = Json(json!({
            "error": error_msg,
        }));
        let mut resp = (status, body).into_response();
        resp.headers_mut().insert(
            GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
            HeaderValue::from_static(retry_hint.as_str()),
        );
        resp
    }
}

/// Converts an [`ErrorExt`] to an [`HttpStatusCode`], returning `503 Service Unavailable`
/// for retryable errors that would otherwise map to a non-retryable status (such as `400` or `500`),
/// and `413 Payload Too Large` when a request's own size exceeds the memory limit.
pub fn error_to_http_status(error: &dyn ErrorExt) -> HttpStatusCode {
    let is_too_large = |cause: Option<&common_memory_manager::Error>| {
        cause.is_some_and(common_memory_manager::Error::is_request_too_large)
    };
    let mut sources = std::iter::successors(error.source(), |&cause| cause.source());
    if is_too_large(error.as_any().downcast_ref())
        || sources.any(|cause| {
            is_too_large(cause.downcast_ref())
                || cause
                    .downcast_ref::<BoxedError>()
                    .is_some_and(|boxed| is_too_large(boxed.as_any().downcast_ref()))
        })
    {
        return HttpStatusCode::PAYLOAD_TOO_LARGE;
    }

    let status = status_code_to_http_status(&error.status_code());
    if error.retry_hint().is_retryable()
        && !matches!(
            status,
            HttpStatusCode::SERVICE_UNAVAILABLE
                | HttpStatusCode::GATEWAY_TIMEOUT
                | HttpStatusCode::TOO_MANY_REQUESTS
        )
    {
        HttpStatusCode::SERVICE_UNAVAILABLE
    } else {
        status
    }
}

/// Converts [StatusCode] to [HttpStatusCode].
pub fn status_code_to_http_status(status_code: &StatusCode) -> HttpStatusCode {
    match status_code {
        StatusCode::Success => HttpStatusCode::OK,
        StatusCode::ResourceNotFound => HttpStatusCode::NOT_FOUND,

        // When a request is cancelled by the client (e.g., by a client side timeout),
        // we should return a gateway timeout status code to the external client.
        StatusCode::Cancelled | StatusCode::DeadlineExceeded => HttpStatusCode::GATEWAY_TIMEOUT,

        StatusCode::Unsupported
        | StatusCode::InvalidArguments
        | StatusCode::SchemaTypeMismatch
        | StatusCode::InvalidSyntax
        | StatusCode::RegionAlreadyExists
        | StatusCode::TableColumnExists
        | StatusCode::TableAlreadyExists
        | StatusCode::DatabaseNotFound
        | StatusCode::TableNotFound
        | StatusCode::TableColumnNotFound
        | StatusCode::PlanQuery
        | StatusCode::DatabaseAlreadyExists
        | StatusCode::TriggerAlreadyExists
        | StatusCode::TriggerNotFound
        | StatusCode::FlowNotFound
        | StatusCode::FlowAlreadyExists => HttpStatusCode::BAD_REQUEST,

        StatusCode::AuthHeaderNotFound
        | StatusCode::InvalidAuthHeader
        | StatusCode::UserNotFound
        | StatusCode::UnsupportedPasswordType
        | StatusCode::UserPasswordMismatch => HttpStatusCode::UNAUTHORIZED,

        StatusCode::PermissionDenied | StatusCode::AccessDenied => HttpStatusCode::FORBIDDEN,

        StatusCode::RateLimited => HttpStatusCode::TOO_MANY_REQUESTS,

        // Users address tables, not regions: a region that is missing, read-only or
        // has moved is a transient state of a restart, migration or repartition,
        // and the client should retry.
        StatusCode::RegionNotFound
        | StatusCode::RegionReadonly
        | StatusCode::RequestOutdated
        | StatusCode::RegionNotReady
        | StatusCode::NotLeader
        | StatusCode::TableUnavailable
        | StatusCode::RegionBusy
        | StatusCode::StorageUnavailable
        | StatusCode::External
        | StatusCode::Suspended => HttpStatusCode::SERVICE_UNAVAILABLE,

        StatusCode::Internal
        | StatusCode::Unexpected
        | StatusCode::IllegalState
        | StatusCode::PartialFailure
        | StatusCode::Unknown
        | StatusCode::RuntimeResourcesExhausted
        | StatusCode::EngineExecuteQuery => HttpStatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use common_error::GREPTIME_DB_HEADER_ERROR_CODE;
    use common_error::ext::PlainError;
    use common_error::mock::MockError;

    use super::*;

    #[test]
    fn resource_not_found_maps_to_http_not_found() {
        assert_eq!(
            status_code_to_http_status(&StatusCode::ResourceNotFound),
            HttpStatusCode::NOT_FOUND
        );
    }

    #[test]
    fn test_transient_states_map_to_service_unavailable() {
        for code in [
            StatusCode::NotLeader,
            StatusCode::RegionNotFound,
            StatusCode::RegionReadonly,
            StatusCode::RequestOutdated,
        ] {
            assert_eq!(
                HttpStatusCode::SERVICE_UNAVAILABLE,
                status_code_to_http_status(&code),
                "{code}"
            );
        }
    }

    #[test]
    fn datafusion_preserves_external_retry_hint() {
        use snafu::IntoError;
        let source = MockError::new(StatusCode::RegionNotFound)
            .with_retry_hint(RetryHint::RetryAfterRouteRefresh);
        let error = DataFusionSnafu
            .into_error(DataFusionError::External(Box::new(BoxedError::new(source))));
        assert_eq!(error.retry_hint(), RetryHint::RetryAfterRouteRefresh);
    }

    #[test]
    fn datafusion_and_collect_recordbatch_preserve_tonic_status() {
        for (code, expected) in [
            (StatusCode::RequestOutdated, "5001"),
            (StatusCode::SchemaTypeMismatch, "1011"),
        ] {
            let source = || {
                DataFusionError::External(Box::new(BoxedError::new(PlainError::new(
                    "neutral error".to_string(),
                    code,
                ))))
            };
            for error in [
                Error::DataFusion {
                    error: source(),
                    location: Location::default(),
                },
                Error::CollectRecordbatch {
                    source: common_recordbatch::error::Error::PollStream {
                        error: source(),
                        location: Location::default(),
                    },
                    location: Location::default(),
                },
            ] {
                let status: tonic::Status = error.into();
                assert_eq!(status.code(), tonic::Code::InvalidArgument);
                assert_eq!(
                    status
                        .metadata()
                        .get(GREPTIME_DB_HEADER_ERROR_CODE)
                        .unwrap()
                        .to_str()
                        .unwrap(),
                    expected,
                );
            }
        }
    }

    #[tokio::test]
    async fn test_storage_write_retry_hints_reach_tonic_status() {
        for hint in [
            RetryHint::NonRetryable,
            RetryHint::Retryable,
            RetryHint::RetryAfterRouteRefresh,
        ] {
            let source =
                BoxedError::new(MockError::new(StatusCode::RequestOutdated).with_retry_hint(hint));
            let completion = common_query::WriteCompletion::new(std::future::ready(Err(source)));
            let error = Error::ExecuteGrpcQuery {
                source: completion.wait().await.unwrap_err(),
                location: Location::default(),
            };
            let status: tonic::Status = error.into();
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
            assert_eq!(
                status
                    .metadata()
                    .get(GREPTIME_DB_HEADER_ERROR_CODE)
                    .unwrap()
                    .to_str()
                    .unwrap(),
                (StatusCode::RequestOutdated as u32).to_string()
            );
            assert_eq!(
                status
                    .metadata()
                    .get(GREPTIME_DB_HEADER_ERROR_RETRY_HINT)
                    .unwrap()
                    .to_str()
                    .unwrap(),
                hint.as_str()
            );
        }
    }

    #[test]
    fn error_to_http_status_preserves_oversized_requests_through_inserter_wrappers() {
        let error = Error::ExecuteGrpcQuery {
            source: BoxedError::new(operator::error::Error::External {
                source: BoxedError::new(Error::MemoryLimitExceeded {
                    source: common_memory_manager::Error::MemoryLimitExceeded {
                        requested_bytes: 2048,
                        limit_bytes: 1024,
                    },
                    location: Location::default(),
                }),
                location: Location::default(),
            }),
            location: Location::default(),
        };
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
        assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
        assert_eq!(
            error_to_http_status(&error),
            HttpStatusCode::PAYLOAD_TOO_LARGE
        );
    }

    #[test]
    fn error_to_http_status_maps_retryable_errors_to_503() {
        // Retryable 400-class error (TableNotFound with RetryAfterRouteRefresh) -> 503 instead of 400
        let stale_route = Error::Other {
            source: BoxedError::new(
                MockError::new(StatusCode::TableNotFound)
                    .with_retry_hint(RetryHint::RetryAfterRouteRefresh),
            ),
            location: Location::default(),
        };
        assert_eq!(
            error_to_http_status(&stale_route),
            HttpStatusCode::SERVICE_UNAVAILABLE
        );

        // RuntimeResourcesExhausted with Retryable -> 503 instead of 500
        let mem_timeout = Error::Other {
            source: BoxedError::new(
                MockError::new(StatusCode::RuntimeResourcesExhausted)
                    .with_retry_hint(RetryHint::Retryable),
            ),
            location: Location::default(),
        };
        assert_eq!(
            error_to_http_status(&mem_timeout),
            HttpStatusCode::SERVICE_UNAVAILABLE
        );

        // Non-retryable TableNotFound -> still 400
        let non_retryable = Error::Other {
            source: BoxedError::new(
                MockError::new(StatusCode::TableNotFound).with_retry_hint(RetryHint::NonRetryable),
            ),
            location: Location::default(),
        };
        assert_eq!(
            error_to_http_status(&non_retryable),
            HttpStatusCode::BAD_REQUEST
        );

        // RateLimited with Retryable -> preserves 429
        let rate_limited = Error::Other {
            source: BoxedError::new(
                MockError::new(StatusCode::RateLimited).with_retry_hint(RetryHint::Retryable),
            ),
            location: Location::default(),
        };
        assert_eq!(
            error_to_http_status(&rate_limited),
            HttpStatusCode::TOO_MANY_REQUESTS
        );
    }

    #[test]
    fn test_into_response_sets_retry_hint_header() {
        for (hint, expected) in [
            (RetryHint::NonRetryable, "non_retryable"),
            (RetryHint::Retryable, "retryable"),
            (
                RetryHint::RetryAfterRouteRefresh,
                "retry_after_route_refresh",
            ),
        ] {
            let error = Error::ExecuteGrpcRequest {
                source: BoxedError::new(
                    MockError::new(StatusCode::RequestOutdated).with_retry_hint(hint),
                ),
                location: Location::default(),
            };
            let response = error.into_response();
            assert_eq!(response.status(), HttpStatusCode::SERVICE_UNAVAILABLE);
            let got = response
                .headers()
                .get(GREPTIME_DB_HEADER_ERROR_RETRY_HINT)
                .expect("x-greptime-err-retry-hint header should be set")
                .to_str()
                .unwrap();
            assert_eq!(got, expected);
        }
    }
}
