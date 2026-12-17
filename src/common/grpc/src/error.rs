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
use std::io;

use common_error::ext::{ErrorExt, RetryHint, retry_hint_from_io_error};
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use datatypes::arrow::error::ArrowError;
use snafu::{ChainCompat, Location, Snafu};

pub type Result<T> = std::result::Result<T, Error>;

/// Checks for a dropped connection in the transport error chain of a gRPC status.
pub fn is_connection_closed(status: &tonic::Status) -> bool {
    // Hyper cancels queued requests when dispatch closes before stream allocation.
    // Tonic also uses Cancelled for timeouts and peer-initiated stream resets.
    if status.code() == tonic::Code::Cancelled {
        return ChainCompat::new(status).any(|source| {
            source
                .downcast_ref::<hyper::Error>()
                .is_some_and(hyper::Error::is_canceled)
        });
    }

    for source in ChainCompat::new(status) {
        let h2_error = source.downcast_ref::<h2::Error>();
        // A graceful shutdown can still reject streams above the last accepted ID.
        if h2_error.is_some_and(|e| {
            e.is_go_away() && e.is_remote() && e.reason() == Some(h2::Reason::NO_ERROR)
        }) {
            return true;
        }

        // Hyper may expose the I/O error directly or leave it wrapped in h2.
        if let Some(error) = source
            .downcast_ref::<io::Error>()
            .or_else(|| h2_error.and_then(h2::Error::get_io))
        {
            return matches!(
                error.kind(),
                io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::NotConnected
                    | io::ErrorKind::UnexpectedEof
            );
        }
    }
    false
}

#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("Invalid client tls config, {}", msg))]
    InvalidTlsConfig { msg: String },

    #[snafu(display("Invalid config file path"))]
    InvalidConfigFilePath {
        #[snafu(source)]
        error: io::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to watch config file"))]
    FileWatch {
        #[snafu(source)]
        source: common_config::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Write type mismatch, column name: {}, expected: {}, actual: {}",
        column_name,
        expected,
        actual
    ))]
    TypeMismatch {
        column_name: String,
        expected: String,
        actual: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to create gRPC channel from '{addr}'"))]
    CreateChannel {
        addr: String,
        #[snafu(source)]
        error: tonic::transport::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to convert Arrow type: {}", from))]
    Conversion {
        from: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to decode FlightData"))]
    DecodeFlightData {
        #[snafu(source)]
        error: api::DecodeError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid FlightData, reason: {}", reason))]
    InvalidFlightData {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Not supported: {}", feat))]
    NotSupported { feat: String },

    #[snafu(display("Failed to serde Json"))]
    SerdeJson {
        #[snafu(source)]
        error: serde_json::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed arrow operation"))]
    Arrow {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: ArrowError,
    },
}

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Error::InvalidTlsConfig { .. }
            | Error::InvalidConfigFilePath { .. }
            | Error::FileWatch { .. }
            | Error::TypeMismatch { .. }
            | Error::InvalidFlightData { .. }
            | Error::NotSupported { .. } => StatusCode::InvalidArguments,

            Error::CreateChannel { .. }
            | Error::Conversion { .. }
            | Error::DecodeFlightData { .. }
            | Error::SerdeJson { .. } => StatusCode::Internal,

            Error::Arrow { .. } => StatusCode::Internal,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn retry_hint(&self) -> RetryHint {
        match self {
            Error::CreateChannel { .. } => RetryHint::Retryable,
            Error::Arrow { error, .. } => retry_hint_from_arrow_error(error),
            Error::FileWatch { source, .. } => source.retry_hint(),
            _ => RetryHint::NonRetryable,
        }
    }
}

fn retry_hint_from_arrow_error(error: &ArrowError) -> RetryHint {
    match error {
        ArrowError::IoError(_, error) => retry_hint_from_io_error(error),
        _ => RetryHint::NonRetryable,
    }
}

#[cfg(test)]
mod tests {
    use hyper::Request;
    use hyper::client::conn::http2;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tonic::Status;

    use super::*;

    #[tokio::test]
    async fn test_connection_closed_before_dispatch() {
        let (client, _server) = tokio::io::duplex(4096);
        let (mut sender, connection) = http2::handshake(TokioExecutor::new(), TokioIo::new(client))
            .await
            .unwrap();
        let response = sender.send_request(Request::new(tonic::body::Body::empty()));
        // Drop the dispatcher with the request still in its queue.
        drop(connection);
        let status = Status::from_error(Box::new(response.await.unwrap_err()));
        assert_eq!(tonic::Code::Cancelled, status.code());
        assert!(is_connection_closed(&status));

        let reset = Status::from_error(Box::new(h2::Error::from(h2::Reason::CANCEL)));
        assert!(!is_connection_closed(&reset));
    }

    #[tokio::test]
    async fn test_goaway_before_stream_is_accepted() {
        let (client, server) = tokio::io::duplex(4096);
        let (client, server) =
            tokio::join!(h2::client::handshake(client), h2::server::handshake(server));
        let (mut sender, connection) = client.unwrap();
        let mut server = server.unwrap();
        let request = Request::builder()
            .uri("http://localhost/")
            .body(())
            .unwrap();
        let (response, _) = sender.send_request(request, true).unwrap();
        drop(sender);

        // Send GOAWAY with last_stream_id = 0 before accepting the request.
        server.abrupt_shutdown(h2::Reason::NO_ERROR);
        assert!(server.accept().await.is_none());
        drop(server);
        let (_, response) = tokio::join!(connection, response);
        let error = response.unwrap_err();
        assert!(error.is_go_away());
        assert!(is_connection_closed(&Status::from_error(Box::new(error))));
    }
}
