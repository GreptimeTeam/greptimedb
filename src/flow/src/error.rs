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

//! Error definition for flow module

use std::any::Any;

use api::v1::CreateTableExpr;
use arrow_schema::ArrowError;
use common_error::ext::{BoxedError, RetryHint};
use common_error::{
    GREPTIME_DB_HEADER_ERROR_RETRY_HINT, define_into_tonic_status, from_err_code_msg_to_header,
};
use common_macro::stack_trace_debug;
use common_query::error::datafusion_status_code;
use common_telemetry::common_error::ext::ErrorExt;
use common_telemetry::common_error::status_code::StatusCode;
use snafu::{Location, Snafu};
use tonic::codegen::http::HeaderValue;
use tonic::metadata::MetadataMap;

use crate::FlowId;

/// This error is used to represent all possible errors that can occur in the flow module.
#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("Flow engine is still recovering"))]
    FlowNotRecovered {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Error encountered while creating flow: {sql}"))]
    CreateFlow {
        sql: String,
        source: BoxedError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Error encountered while creating sink table for flow: {create:?}"))]
    CreateSinkTable {
        create: CreateTableExpr,
        source: BoxedError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Time error"))]
    Time {
        source: common_time::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("No available frontend found after timeout: {timeout:?}, context: {context}"))]
    NoAvailableFrontend {
        timeout: std::time::Duration,
        context: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("External error"))]
    External {
        source: BoxedError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Internal error"))]
    Internal {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Table not found: {name}"))]
    TableNotFound {
        name: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Table not found: {msg}, meta error: {source}"))]
    TableNotFoundMeta {
        source: common_meta::error::Error,
        msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Flow not found, id={id}"))]
    FlowNotFound {
        id: FlowId,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to list flows in flownode={id:?}"))]
    ListFlows {
        id: Option<common_meta::FlownodeId>,
        source: common_meta::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Flow already exist, id={id}"))]
    FlowAlreadyExist {
        id: FlowId,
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

    #[snafu(display("Invalid query: {reason}"))]
    InvalidQuery {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Flow plan error: {reason}"))]
    Plan {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Unsupported: {reason}"))]
    Unsupported {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Permission denied: {reason}"))]
    PermissionDenied {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Datatypes error: {source} with extra message: {extra}"))]
    Datatypes {
        source: datatypes::Error,
        extra: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Arrow error: {raw:?} in context: {context}"))]
    Arrow {
        #[snafu(source)]
        raw: ArrowError,
        context: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Datafusion error: {raw:?} in context: {context}"))]
    Datafusion {
        #[snafu(source)]
        raw: datafusion_common::DataFusionError,
        context: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Unexpected: {reason}"))]
    Unexpected {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Illegal check task state: {reason}"))]
    IllegalCheckTaskState {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Failed to sync with check task for flow {} with allow_drop={}",
        flow_id,
        allow_drop
    ))]
    SyncCheckTask {
        flow_id: FlowId,
        allow_drop: bool,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to start server"))]
    StartServer {
        #[snafu(implicit)]
        location: Location,
        source: servers::error::Error,
    },

    #[snafu(display("Failed to shutdown server"))]
    ShutdownServer {
        #[snafu(implicit)]
        location: Location,
        source: servers::error::Error,
    },

    #[snafu(display("Failed to parse address {}", addr))]
    ParseAddr {
        addr: String,
        #[snafu(source)]
        error: std::net::AddrParseError,
    },

    #[snafu(display("Invalid request: {context}"))]
    InvalidRequest {
        context: String,
        source: client::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to encode logical plan in substrait"))]
    SubstraitEncodeLogicalPlan {
        #[snafu(implicit)]
        location: Location,
        source: substrait::error::Error,
    },

    #[snafu(display("Failed to convert column schema to proto column def"))]
    ConvertColumnSchema {
        #[snafu(implicit)]
        location: Location,
        source: operator::error::Error,
    },

    #[snafu(display("Failed to create channel manager for gRPC client"))]
    InvalidClientConfig {
        #[snafu(implicit)]
        location: Location,
        source: common_grpc::error::Error,
    },
}

/// Flow clients read the last [`StackError`](common_error::ext::StackError) from
/// the header. Mask both the header and gRPC message for Internal and Unknown.
pub fn to_status_with_last_err(err: impl ErrorExt) -> tonic::Status {
    let code = err.status_code();
    if code.should_log_error() {
        common_telemetry::error!(err; "Failed to handle flow request");
    } else {
        common_telemetry::debug!("Failed to handle flow request, err: {:?}", err);
    }
    let (msg, last_err_msg) = if matches!(code, StatusCode::Internal | StatusCode::Unknown) {
        let msg = err.output_msg();
        (msg.clone(), msg)
    } else {
        (
            err.to_string(),
            common_error::ext::StackError::last(&err).to_string(),
        )
    };
    let mut header = from_err_code_msg_to_header(code as u32, &last_err_msg);
    header.insert(
        GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
        HeaderValue::from_static(err.retry_hint().as_str()),
    );

    tonic::Status::with_metadata(
        tonic::Code::InvalidArgument,
        msg,
        MetadataMap::from_headers(header),
    )
}

/// Result type for flow module
pub type Result<T> = std::result::Result<T, Error>;

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::JoinTask { .. } => StatusCode::Internal,
            Self::NoAvailableFrontend { .. } => StatusCode::StorageUnavailable,
            Self::FlowNotRecovered { .. } => StatusCode::IllegalState,
            Self::Datafusion { raw, .. } => datafusion_status_code::<Self>(raw, None),
            Self::FlowAlreadyExist { .. } => StatusCode::TableAlreadyExists,
            Self::TableNotFound { .. }
            | Self::TableNotFoundMeta { .. }
            | Self::ListFlows { .. } => StatusCode::TableNotFound,
            Self::FlowNotFound { .. } => StatusCode::FlowNotFound,
            Self::Plan { .. } | Self::Datatypes { .. } => StatusCode::PlanQuery,
            Self::PermissionDenied { .. } => StatusCode::PermissionDenied,
            Self::CreateFlow { source, .. } => {
                if source.status_code() == StatusCode::PermissionDenied {
                    StatusCode::PermissionDenied
                } else {
                    StatusCode::EngineExecuteQuery
                }
            }
            Self::CreateSinkTable { .. } | Self::Arrow { .. } | Self::Time { .. } => {
                StatusCode::EngineExecuteQuery
            }
            Self::Unexpected { .. }
            | Self::SyncCheckTask { .. }
            | Self::IllegalCheckTaskState { .. } => StatusCode::Unexpected,
            Self::Unsupported { .. } => StatusCode::Unsupported,
            Self::External { source, .. } => source.status_code(),
            Self::Internal { .. } => StatusCode::Internal,
            Self::StartServer { source, .. } | Self::ShutdownServer { source, .. } => {
                source.status_code()
            }

            Self::InvalidQuery { .. }
            | Self::InvalidRequest { .. }
            | Self::ParseAddr { .. }
            | Self::InvalidClientConfig { .. } => StatusCode::InvalidArguments,

            Error::SubstraitEncodeLogicalPlan { source, .. } => source.status_code(),

            Error::ConvertColumnSchema { source, .. } => source.status_code(),
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn retry_hint(&self) -> RetryHint {
        match self {
            Self::FlowNotRecovered { .. } | Self::NoAvailableFrontend { .. } => {
                RetryHint::Retryable
            }

            Self::CreateFlow { source, .. }
            | Self::CreateSinkTable { source, .. }
            | Self::External { source, .. } => source.retry_hint(),

            Self::Time { source, .. } => source.retry_hint(),
            Self::TableNotFoundMeta { source, .. } | Self::ListFlows { source, .. } => {
                source.retry_hint()
            }
            Self::Datatypes { source, .. } => source.retry_hint(),
            Self::StartServer { source, .. } | Self::ShutdownServer { source, .. } => {
                source.retry_hint()
            }
            Self::InvalidRequest { source, .. } => source.retry_hint(),
            Self::SubstraitEncodeLogicalPlan { source, .. } => source.retry_hint(),
            Self::ConvertColumnSchema { source, .. } => source.retry_hint(),
            Self::InvalidClientConfig { source, .. } => source.retry_hint(),

            _ => RetryHint::NonRetryable,
        }
    }
}

define_into_tonic_status!(Error);

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use common_error::ext::PlainError;

    use super::*;

    #[test]
    fn test_flow_status_preserves_recovery_and_availability_errors() {
        for (error, code) in [
            (FlowNotRecoveredSnafu.build(), StatusCode::IllegalState),
            (
                NoAvailableFrontendSnafu {
                    timeout: Duration::from_secs(1),
                    context: "probe failed",
                }
                .build(),
                StatusCode::StorageUnavailable,
            ),
        ] {
            let message = error.to_string();
            let status = to_status_with_last_err(error);
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
            assert_eq!(status.message(), message);
            let err = client::Error::from(status);
            assert_eq!(err.status_code(), code);
            assert_eq!(err.retry_hint(), RetryHint::Retryable);
            assert!(err.output_msg().contains(&message));
        }
    }

    #[test]
    fn test_flow_status_masks_private_messages() {
        for code in [StatusCode::Internal, StatusCode::Unknown] {
            let status =
                to_status_with_last_err(PlainError::new("private details".to_string(), code));
            let expected = format!("Internal error: {}", code as u32);
            assert_eq!(status.message(), expected);
            assert_eq!(
                status
                    .metadata()
                    .get(common_error::GREPTIME_DB_HEADER_ERROR_MSG)
                    .unwrap(),
                expected.as_str()
            );
            assert_eq!(client::Error::from(status).status_code(), code);
        }
    }
}
