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

//! Errors returned by sketch operations.

use std::any::Any;

use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use snafu::Snafu;

/// Errors for sketch inputs and state encoding.
#[derive(Snafu)]
#[stack_trace_debug]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// Invalid configuration, value, or serialized input.
    #[snafu(display("Invalid sketch input: {error}"))]
    InvalidInput {
        #[snafu(source)]
        error: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A weighted update or merge would exceed the representable population.
    #[snafu(display("Sketch total weight exceeds u64::MAX"))]
    WeightOverflow,

    /// An in-memory state could not be serialized.
    #[snafu(display("Failed to encode sketch: {error}"))]
    Encode {
        #[snafu(source)]
        error: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::InvalidInput { .. } | Self::WeightOverflow => StatusCode::InvalidArguments,
            Self::Encode { .. } => StatusCode::Unexpected,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// The result of a sketch operation.
pub type Result<T> = std::result::Result<T, Error>;
