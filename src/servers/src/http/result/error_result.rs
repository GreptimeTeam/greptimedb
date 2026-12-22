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

use axum::Json;
use axum::http::StatusCode as HttpStatusCode;
use axum::response::{IntoResponse, Response};
use common_error::ext::ErrorExt;
use common_error::from_err_code_msg_to_header;
use common_error::status_code::StatusCode;
use common_telemetry::{debug, error};
use serde::{Deserialize, Serialize};

use crate::error::status_code_to_http_status;

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct ErrorResponse {
    code: u32,
    error: String,
    execution_time_ms: u64,
    /// Overrides the HTTP status derived from `code`, which cannot tell a
    /// retryable or oversized write from other errors with the same code.
    #[serde(skip)]
    http_status: Option<HttpStatusCode>,
}

impl ErrorResponse {
    pub fn from_error(error: impl ErrorExt) -> Self {
        let code = error.status_code();
        if code.should_log_error() {
            error!(error; "Failed to handle HTTP request");
        } else {
            debug!("Failed to handle HTTP request, err: {:?}", error);
        }
        ErrorResponse {
            code: code as u32,
            error: error.output_msg(),
            execution_time_ms: 0,
            http_status: None,
        }
    }

    pub fn from_error_message(code: StatusCode, msg: String) -> Self {
        if code.should_log_error() {
            error!("Failed to handle HTTP request: {}", msg);
        } else {
            debug!("Failed to handle HTTP request: {}", msg);
        }
        ErrorResponse {
            code: code as u32,
            error: msg,
            execution_time_ms: 0,
            http_status: None,
        }
    }

    pub fn with_execution_time(mut self, execution_time: u64) -> Self {
        self.execution_time_ms = execution_time;
        self
    }

    pub(crate) fn with_http_status(mut self, http_status: HttpStatusCode) -> Self {
        self.http_status = Some(http_status);
        self
    }

    pub(crate) fn http_status(&self) -> HttpStatusCode {
        self.http_status.unwrap_or_else(|| {
            let status = StatusCode::from_u32(self.code).unwrap_or(StatusCode::Unknown);
            status_code_to_http_status(&status)
        })
    }

    pub fn code(&self) -> u32 {
        self.code
    }

    pub fn error(&self) -> &str {
        &self.error
    }

    pub(crate) fn into_message(self) -> String {
        self.error
    }
}

impl IntoResponse for ErrorResponse {
    fn into_response(self) -> Response {
        let code = self.code;
        let execution_time = self.execution_time_ms;
        let status_code = self.http_status();
        let new_header = from_err_code_msg_to_header(
            code,
            &format!(
                "error: {}, execution_time_ms: {}",
                self.error, execution_time
            ),
        );
        let mut resp = Json(self).into_response();
        resp.headers_mut().extend(new_header);

        (status_code, resp).into_response()
    }
}
