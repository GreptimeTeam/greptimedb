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

use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::IntoResponse;
use common_query::prelude::GREPTIME_PHYSICAL_TABLE;
use session::context::QueryContext;

use crate::http::header::GREPTIME_DB_HEADER_METRICS;
use crate::query_handler::PromStoreResponse;

pub const PHYSICAL_TABLE_PARAM: &str = "physical_table";

/// Resolves the physical target shared by metric writes, DDL and worker keys.
pub fn physical_table_name(ctx: &QueryContext) -> &str {
    ctx.extension(PHYSICAL_TABLE_PARAM)
        .unwrap_or(GREPTIME_PHYSICAL_TABLE)
}

impl IntoResponse for PromStoreResponse {
    fn into_response(self) -> axum::response::Response {
        let mut header_map = HeaderMap::new();
        header_map.insert(&header::CONTENT_TYPE, self.content_type);
        header_map.insert(&header::CONTENT_ENCODING, self.content_encoding);

        let metrics = if self.resp_metrics.is_empty() {
            None
        } else {
            serde_json::to_string(&self.resp_metrics).ok()
        };
        if let Some(m) = metrics.and_then(|m| HeaderValue::from_str(&m).ok()) {
            header_map.insert(&GREPTIME_DB_HEADER_METRICS, m);
        }

        (header_map, self.body).into_response()
    }
}
