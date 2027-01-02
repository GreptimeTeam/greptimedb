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

use crate::error::{PprofSnafu, ReportJoinSnafu, Result};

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
        self.capture(true).await
    }

    async fn capture(&self, attribute: bool) -> Result<pprof::Report> {
        let builder = pprof::ProfilerGuardBuilder::default().frequency(self.frequency);
        // Snapshotting plans already running at capture start can be expensive.
        let capture = if attribute && crate::query_attribution_enabled() {
            Some(
                tokio::task::spawn_blocking(crate::token::capture::Capture::begin)
                    .await
                    .context(ReportJoinSnafu)?
                    .context(PprofSnafu)?,
            )
        } else {
            None
        };
        let builder = if capture.is_some() {
            // SAFETY: the callback only loads a native, const-initialized TLS atomic without
            // initialization, allocation, locking or unwinding in SIGPROF.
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
        // Symbolizing thousands of stacks can monopolize an RPC worker for
        // seconds. Keep the guard and its metadata together until resolution.
        tokio::task::spawn_blocking(move || {
            let mut report = guard.report().build().context(PprofSnafu)?;
            drop(guard);
            if let Some(capture) = capture {
                capture.resolve(&mut report);
            }
            Ok(report)
        })
        .await
        .context(ReportJoinSnafu)?
    }

    /// Profiles and returns a generated text.
    pub async fn dump_text(&self) -> Result<String> {
        let report = self.capture(false).await?;
        let text = format!("{report:?}");
        Ok(text)
    }

    /// Profiles and returns a generated flamegraph.
    pub async fn dump_flamegraph(&self) -> Result<Vec<u8>> {
        self.dump_view(false, false, None).await
    }

    pub async fn dump_view(
        &self,
        by_query: bool,
        by_plan: bool,
        query_id: Option<&str>,
    ) -> Result<Vec<u8>> {
        let mut body: Vec<u8> = Vec::new();

        let mut report = self.capture(by_query || query_id.is_some()).await?;
        if let Some(labels) = &mut report.context_labels {
            if let Some(id) = query_id {
                report.data.retain(|k, _| {
                    labels.get(&k.sample_context).is_some_and(|fields| {
                        fields
                            .iter()
                            .any(|(key, value)| *key == "query_id" && value == id)
                    })
                });
            }
            if by_query {
                for fields in labels.values_mut() {
                    fields.retain(|(key, _)| {
                        *key == "query_id" || (by_plan && *key == "physical_plan")
                    });
                    // Folded SVG stacks require one line per sample. Preserve
                    // indentation in the protobuf, collapse line breaks only here.
                    for (key, value) in fields.iter_mut() {
                        if *key == "physical_plan" {
                            *value = value
                                .trim_end()
                                .replace(['\r', '\n'], " / ")
                                .replace(';', "；");
                        }
                    }
                    fields.reverse();
                }
            }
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
