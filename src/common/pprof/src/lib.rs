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

#[cfg(all(unix, feature = "pprof"))]
pub mod nix;

pub mod token;

enum Attribution {
    Disabled,
    Redacted,
    Unredacted,
}

static QUERY_ATTRIBUTION: std::sync::OnceLock<Attribution> = std::sync::OnceLock::new();

/// Initialize once when a query engine installs its process-wide task tracer.
pub fn init_query_attribution(unredacted: bool, install: impl FnOnce() -> bool) {
    QUERY_ATTRIBUTION.get_or_init(|| {
        // Darwin can allocate on first TLS access inside SIGPROF.
        if !cfg!(all(target_os = "linux", feature = "pprof")) || !install() {
            Attribution::Disabled
        } else if unredacted {
            Attribution::Unredacted
        } else {
            Attribution::Redacted
        }
    });
}

/// Whether the SQL task tracer is installed in this process.
pub fn query_attribution_enabled() -> bool {
    matches!(
        QUERY_ATTRIBUTION.get(),
        Some(Attribution::Redacted | Attribution::Unredacted)
    )
}

/// Whether this process explicitly opted in to exposing unredacted plans.
pub fn unredacted_plan_enabled() -> bool {
    matches!(QUERY_ATTRIBUTION.get(), Some(Attribution::Unredacted))
}

#[cfg(feature = "pprof")]
pub mod error {
    use std::any::Any;

    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_macro::stack_trace_debug;
    use snafu::{Location, Snafu};

    #[derive(Snafu)]
    #[stack_trace_debug]
    #[snafu(visibility(pub(crate)))]
    pub enum Error {
        #[cfg(unix)]
        #[snafu(display("Pprof error"))]
        Pprof {
            #[snafu(source)]
            error: pprof::Error,
            #[snafu(implicit)]
            location: Location,
        },

        #[cfg(unix)]
        #[snafu(display("Failed to join CPU report generation"))]
        ReportJoin {
            #[snafu(source)]
            error: tokio::task::JoinError,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Pprof is unsupported on this platform"))]
        Unsupported {
            #[snafu(implicit)]
            location: Location,
        },
    }

    pub type Result<T> = std::result::Result<T, Error>;

    impl ErrorExt for Error {
        fn status_code(&self) -> StatusCode {
            match self {
                #[cfg(unix)]
                Error::Pprof { .. } | Error::ReportJoin { .. } => StatusCode::Unexpected,
                Error::Unsupported { .. } => StatusCode::Unsupported,
            }
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }
}

#[cfg(all(not(unix), feature = "pprof"))]
pub mod dummy {
    use std::time::Duration;

    use crate::error::{Result, UnsupportedSnafu};

    /// Dummpy CPU profiler utility.
    #[derive(Debug)]
    pub struct Profiling {}

    impl Profiling {
        /// Creates a new profiler.
        pub fn new(_duration: Duration, _frequency: i32) -> Profiling {
            Profiling {}
        }

        /// Profiles and returns a generated text.
        pub async fn dump_text(&self) -> Result<String> {
            UnsupportedSnafu {}.fail()
        }

        /// Profiles and returns a generated flamegraph.
        pub async fn dump_flamegraph(&self) -> Result<Vec<u8>> {
            UnsupportedSnafu {}.fail()
        }

        /// Profiles and returns a generated proto.
        pub async fn dump_proto(&self) -> Result<Vec<u8>> {
            UnsupportedSnafu {}.fail()
        }
    }
}

#[cfg(all(not(unix), feature = "pprof"))]
pub use dummy::Profiling;
#[cfg(all(unix, feature = "pprof"))]
pub use nix::Profiling;
