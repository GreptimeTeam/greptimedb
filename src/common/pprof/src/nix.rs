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

use std::time::Duration;

use pprof::protos::Message;
use snafu::ResultExt;

use crate::error::{PprofSnafu, Result};

/// CPU profiler utility.
// Inspired by https://github.com/datafuselabs/databend/blob/67f445e83cd4eceda98f6c1c114858929d564029/src/common/base/src/base/profiling.rs
#[derive(Debug)]
pub struct Profiling {
    /// Sample duration.
    duration: Duration,
    /// Sample frequency.
    frequency: i32,
}

impl Profiling {
    /// Creates a new profiler.
    pub fn new(duration: Duration, frequency: i32) -> Profiling {
        Profiling {
            duration,
            frequency,
        }
    }

    /// Profiles and returns a generated pprof report.
    pub async fn report(&self) -> Result<pprof::Report> {
        let builder = pprof::ProfilerGuardBuilder::default().frequency(self.frequency);
        #[cfg(all(feature = "query-token", target_arch = "x86_64", target_os = "linux"))]
        // SAFETY: the callback reads one aligned local-exec TLS word, without
        // initialization, allocation, locking or unwinding in SIGPROF.
        let builder = if crate::query_attribution_enabled() {
            unsafe { builder.sample_context("query_id", || crate::token::Token::current().0) }
        } else {
            builder
        };
        // `pprof` provides the blocklist only on these architectures.
        #[cfg(any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64",
            target_arch = "loongarch64"
        ))]
        let builder = builder.blocklist(&["libc", "libgcc", "pthread", "vdso"]);
        let guard = builder.build().context(PprofSnafu)?;
        tokio::time::sleep(self.duration).await;
        guard.report().build().context(PprofSnafu)
    }

    /// Profiles and returns a generated text.
    pub async fn dump_text(&self) -> Result<String> {
        let report = self.report().await?;
        let text = format!("{report:?}");
        Ok(text)
    }

    /// Profiles and returns a generated flamegraph.
    pub async fn dump_flamegraph(&self) -> Result<Vec<u8>> {
        self.dump_view(false, None).await
    }

    pub async fn dump_view(&self, by_query: bool, query_id: Option<u64>) -> Result<Vec<u8>> {
        let mut body: Vec<u8> = Vec::new();

        let mut report = self.report().await?;
        if let Some(id) = query_id {
            report.data.retain(|k, _| k.sample_context == id);
        }
        if by_query {
            report.flamegraph_grouped_by_context(&mut body)
        } else {
            report.flamegraph(&mut body)
        }
        .context(PprofSnafu)?;

        Ok(body)
    }

    /// Profiles and returns a generated proto.
    pub async fn dump_proto(&self) -> Result<Vec<u8>> {
        let report = self.report().await?;
        // Generate google’s pprof format report.
        let profile = report.pprof().context(PprofSnafu)?;
        let body = profile.encode_to_vec();

        Ok(body)
    }
}
