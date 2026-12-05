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

use common_error::define_from_tonic_status;
use common_error::ext::{BoxedError, ErrorExt, RetryHint, StackError, SubmissionDisposition};
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use snafu::{Location, OptionExt, Snafu, location};
use tonic::Code;
use tonic::metadata::errors::InvalidMetadataValue;

#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display(
        "Region request has {} failed entries; {}",
        response.failures.len(),
        response.first_failure().map(|(index, error)| format!("entry {index}: {}", error.output_msg())).unwrap_or_default()
    ))]
    PartialRegion {
        response: Box<api::region::BatchRegionResponse<Error>>,
    },

    #[snafu(display("Illegal Flight messages, reason: {}", reason))]
    IllegalFlightMessages {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to do Flight get, addr: {}, code: {}", addr, tonic_code))]
    FlightGet {
        addr: String,
        tonic_code: Code,
        source: BoxedError,
    },

    #[snafu(display(
        "Failed to receive Flight data from {}, code: {}: {}",
        addr,
        tonic_code,
        message
    ))]
    FlightStream {
        addr: String,
        tonic_code: Code,
        message: String,
        source: BoxedError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to convert FlightData"))]
    ConvertFlightData {
        #[snafu(implicit)]
        location: Location,
        source: common_grpc::Error,
    },

    #[snafu(display("Illegal GRPC client state: {}", err_msg))]
    IllegalGrpcClientState {
        err_msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Missing required field in protobuf, field: {}", field))]
    MissingField {
        field: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to create gRPC channel, peer address: {}", addr))]
    CreateChannel {
        addr: String,
        #[snafu(implicit)]
        location: Location,
        source: common_grpc::error::Error,
    },

    #[snafu(display("Failed to create Tls channel manager"))]
    CreateTlsChannel {
        #[snafu(implicit)]
        location: Location,
        source: common_grpc::error::Error,
    },

    #[snafu(display("Failed to request RegionServer {}, code: {}", addr, code))]
    RegionServer {
        addr: String,
        code: Code,
        source: BoxedError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to request FlowServer {}, code: {}", addr, code))]
    FlowServer {
        addr: String,
        code: Code,
        source: BoxedError,
        #[snafu(implicit)]
        location: Location,
    },

    // Server error carried in a protobuf response status.
    #[snafu(display("{}", msg))]
    Server {
        code: StatusCode,
        msg: String,
        retry_hint: RetryHint,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Illegal Database response: {err_msg}"))]
    IllegalDatabaseResponse {
        err_msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid Tonic metadata value"))]
    InvalidTonicMetadataValue {
        #[snafu(source)]
        error: InvalidMetadataValue,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to convert Schema"))]
    ConvertSchema {
        #[snafu(implicit)]
        location: Location,
        source: datatypes::error::Error,
    },

    #[snafu(display("{}", msg))]
    Tonic {
        code: StatusCode,
        msg: String,
        tonic_code: Code,
        retry_hint: RetryHint,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("External error"))]
    External {
        #[snafu(implicit)]
        location: Location,
        source: BoxedError,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

/// Carries submission disposition inside `Error::RegionServer::source` without
/// changing the public variant fields.
pub(crate) struct RegionServerError {
    source: Error,
    submission_disposition: SubmissionDisposition,
}

impl RegionServerError {
    pub(crate) fn new(source: Error, submission_disposition: SubmissionDisposition) -> Self {
        Self {
            source,
            submission_disposition,
        }
    }
}

impl std::fmt::Display for RegionServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.source, f)
    }
}

impl std::fmt::Debug for RegionServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.source, f)
    }
}

impl std::error::Error for RegionServerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.source()
    }
}

impl StackError for RegionServerError {
    fn debug_fmt(&self, layer: usize, buf: &mut Vec<String>) {
        self.source.debug_fmt(layer, buf)
    }

    fn next(&self) -> Option<&dyn StackError> {
        self.source.next()
    }
}

impl ErrorExt for RegionServerError {
    fn status_code(&self) -> StatusCode {
        self.source.status_code()
    }

    fn retry_hint(&self) -> RetryHint {
        self.source.retry_hint()
    }

    fn submission_disposition(&self) -> Option<SubmissionDisposition> {
        Some(self.submission_disposition)
    }

    fn as_any(&self) -> &dyn Any {
        self.source.as_any()
    }
}

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Error::PartialRegion { response } => response
                .first_failure()
                .map_or(StatusCode::Internal, |(_, error)| error.status_code()),
            Error::IllegalFlightMessages { .. }
            | Error::MissingField { .. }
            | Error::IllegalDatabaseResponse { .. } => StatusCode::Internal,

            Error::Server { code, .. } | Error::Tonic { code, .. } => *code,
            Error::FlightGet { source, .. }
            | Error::FlightStream { source, .. }
            | Error::RegionServer { source, .. }
            | Error::FlowServer { source, .. } => source.status_code(),
            Error::CreateChannel { source, .. }
            | Error::ConvertFlightData { source, .. }
            | Error::CreateTlsChannel { source, .. } => source.status_code(),
            Error::IllegalGrpcClientState { .. } => StatusCode::Unexpected,
            Error::InvalidTonicMetadataValue { .. } => StatusCode::InvalidArguments,
            Error::ConvertSchema { source, .. } => source.status_code(),
            Error::External { source, .. } => source.status_code(),
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn retry_hint(&self) -> RetryHint {
        match self {
            Error::PartialRegion { .. } => RetryHint::Retryable,
            Error::Tonic { retry_hint, .. } | Error::Server { retry_hint, .. } => *retry_hint,
            Error::FlightGet { source, .. }
            | Error::FlightStream { source, .. }
            | Error::FlowServer { source, .. }
            | Error::External { source, .. } => source.retry_hint(),
            Error::RegionServer { code, source, .. } => {
                let hint = source.retry_hint();
                // Preserve the transport retry policy previously applied by should_retry().
                if !hint.is_retryable()
                    && matches!(
                        code,
                        Code::Unavailable | Code::Cancelled | Code::DeadlineExceeded
                    )
                {
                    RetryHint::Retryable
                } else {
                    hint
                }
            }
            Error::ConvertFlightData { source, .. }
            | Error::CreateChannel { source, .. }
            | Error::CreateTlsChannel { source, .. } => source.retry_hint(),
            Error::ConvertSchema { source, .. } => source.retry_hint(),
            _ => RetryHint::NonRetryable,
        }
    }

    fn submission_disposition(&self) -> Option<SubmissionDisposition> {
        match self {
            Error::RegionServer { source, .. } => source.submission_disposition(),
            Error::External { source, .. } => source.submission_disposition(),
            _ => None,
        }
    }
}

define_from_tonic_status!(Error, Tonic);

impl From<Error> for common_meta::error::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::PartialRegion { response } => Self::PartialRegion {
                response: Box::new(api::region::BatchRegionResponse {
                    affected_rows: response.affected_rows,
                    extensions: response.extensions,
                    failures: response
                        .failures
                        .into_iter()
                        .map(|(index, error)| (index, error.into()))
                        .collect(),
                }),
            },
            error => Self::External {
                source: BoxedError::new(error),
                location: location!(),
            },
        }
    }
}

impl Error {
    /// Returns the gRPC status code if this error is caused by a gRPC request failure.
    pub fn tonic_code(&self) -> Option<Code> {
        match self {
            Self::FlightGet { tonic_code, .. }
            | Self::FlightStream { tonic_code, .. }
            | Self::RegionServer {
                code: tonic_code, ..
            }
            | Self::FlowServer {
                code: tonic_code, ..
            }
            | Self::Tonic { tonic_code, .. } => Some(*tonic_code),
            _ => None,
        }
    }

    /// Returns true if the error is a connection error that may be resolved by retrying the request.
    pub fn is_connection_error(&self) -> bool {
        matches!(self.tonic_code(), Some(Code::Unavailable))
    }

    pub fn should_retry(&self) -> bool {
        self.retry_hint().is_retryable()
            || self.is_connection_error()
            || matches!(
                self.tonic_code(),
                Some(Code::Cancelled) | Some(Code::DeadlineExceeded)
            )
    }
}

impl Error {
    /// Decodes an application error carried in a protobuf response.
    pub(crate) fn try_from_response_status(status: &api::v1::Status) -> Result<Self> {
        let code = StatusCode::from_u32(status.status_code).with_context(|| {
            IllegalDatabaseResponseSnafu {
                err_msg: format!("Unknown server status: {}", status.status_code),
            }
        })?;
        Ok(ServerSnafu {
            code,
            msg: status.err_msg.clone(),
            retry_hint: status.retry_hint.parse().unwrap_or(RetryHint::NonRetryable),
        }
        .build())
    }
}
