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

use std::collections::HashMap;

use common_telemetry::debug;
use headers::UserAgent;
use serde_json::Value as JsonValue;

pub const JAEGER_QUERY_TABLE_NAME_KEY: &str = "jaeger_query_table_name";

#[derive(Debug, Default, PartialEq)]
pub struct QueryTraceParams {
    pub service_name: Option<String>,
    pub operation_name: Option<String>,

    // The limit of the number of traces to return.
    pub limit: Option<usize>,

    // Select the traces with the given tags(span attributes).
    pub tags: Option<HashMap<String, JsonValue>>,

    // The unit of the following time related parameters is nanoseconds.
    pub start_time: Option<i64>,
    pub end_time: Option<i64>,
    pub min_duration: Option<u64>,
    pub max_duration: Option<u64>,

    /// Fetch all spans of matching traces, including spans outside the search window.
    pub fetch_full_trace: bool,

    // The user agent of the trace query, mainly find traces
    pub user_agent: TraceUserAgent,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub enum TraceUserAgent {
    Grafana,
    // Jaeger-UI does not actually send user agent
    // But it's a jaeger API, so let's treat it as jaeger
    #[default]
    Jaeger,
}

impl From<UserAgent> for TraceUserAgent {
    fn from(value: UserAgent) -> Self {
        let ua_str = value.as_str().to_lowercase();
        debug!("received user agent: {}", ua_str);
        if ua_str.contains("grafana") {
            Self::Grafana
        } else {
            Self::Jaeger
        }
    }
}
