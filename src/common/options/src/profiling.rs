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

use serde::{Deserialize, Serialize};

/// The profiling options.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct ProfilingOptions {
    /// Whether to enable experimental query attribution for CPU profiles.
    ///
    /// When enabled on Linux, `/debug/prof/cpu` labels samples from HTTP SQL
    /// and PromQL queries with their query ID, statement number, and local
    /// physical plan. Requires a restart. Default is true.
    pub experimental_enable_query_attribution: bool,
}

impl Default for ProfilingOptions {
    fn default() -> Self {
        Self {
            experimental_enable_query_attribution: true,
        }
    }
}
