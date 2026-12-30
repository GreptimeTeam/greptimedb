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

use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use common_query::error::{datafusion_external_error, datafusion_retry_hint};
use prost::{DecodeError, EncodeError};
use snafu::{Location, Snafu};

#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("Failed to decode substrait relation"))]
    DecodeRel {
        #[snafu(source)]
        error: DecodeError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to encode substrait relation"))]
    EncodeRel {
        #[snafu(source)]
        error: EncodeError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to encode DataFusion plan"))]
    EncodeDfPlan {
        #[snafu(source)]
        error: datafusion::error::DataFusionError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to decode DataFusion plan"))]
    DecodeDfPlan {
        #[snafu(source)]
        error: datafusion::error::DataFusionError,
        #[snafu(implicit)]
        location: Location,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Error::EncodeRel { .. } | Error::DecodeRel { .. } => StatusCode::InvalidArguments,
            Error::EncodeDfPlan { .. } => StatusCode::Unexpected,
            Error::DecodeDfPlan { error, .. } => datafusion_external_error::<Self>(error)
                .map_or(StatusCode::Unexpected, ErrorExt::status_code),
        }
    }

    fn retry_hint(&self) -> RetryHint {
        match self {
            Error::DecodeDfPlan { error, .. } => datafusion_retry_hint::<Self>(error),
            _ => RetryHint::NonRetryable,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use common_error::ext::BoxedError;
    use common_error::mock::MockError;
    use datafusion::error::DataFusionError;
    use snafu::IntoError;

    use super::*;

    #[test]
    fn test_decode_preserves_external_error() {
        for code in [StatusCode::RegionNotFound, StatusCode::RegionNotReady] {
            let cause = MockError::new(code).with_retry_hint(RetryHint::RetryAfterRouteRefresh);
            let error = DecodeDfPlanSnafu
                .into_error(DataFusionError::External(Box::new(BoxedError::new(cause))));
            assert_eq!(error.status_code(), code);
            assert_eq!(error.retry_hint(), RetryHint::RetryAfterRouteRefresh);
        }

        let error = DecodeDfPlanSnafu.into_error(DataFusionError::Plan("malformed plan".into()));
        assert_eq!(error.status_code(), StatusCode::Unexpected);
        assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
    }
}
