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

//! Protocol handlers, request types and resource accounting shared by the
//! database and network listeners. Listener construction lives in `servers`.

pub mod addrs;
pub mod batcher;
pub mod error;
pub mod exemplar;
pub mod grpc;
pub mod hint_headers;
pub mod http;
pub mod influxdb;
pub mod interceptor;
pub mod metrics;
pub mod metrics_handler;
pub mod opentsdb;
pub mod otel_arrow;
pub mod otlp;
pub mod pipeline;
pub mod postgres;
pub mod prom_remote_write;
pub(crate) mod prom_row_builder;
pub mod prom_store;
pub mod prometheus;
pub mod prometheus_handler;
pub mod query_handler;
pub mod repeated_field;
pub mod request_memory_limiter;
pub mod request_memory_metrics;
mod row_writer;
pub mod semantic;
pub mod server;
pub mod tls;

use datafusion_expr::LogicalPlan;
use sql::statements::statement::Statement;

/// Cached sql plan or statement for database interfaces
#[derive(Clone, Debug)]
pub enum SqlPlan {
    /// Hardcoded SQL shortcuts
    Shortcut(String),
    /// Datafusion parsed execution plan with the original statement
    Plan(LogicalPlan, Statement),
    /// Parsed statement when execution is not managed by datafusion
    /// eg. CREATE TABLE
    /// The String is the original query string to avoid AST round-trip issues
    Statement(Statement, String),
}

const _: fn(&SqlPlan) = |plan| {
    fn assert_send_sync<T: Send + Sync>(_: &T) {}
    match plan {
        SqlPlan::Shortcut(s) => assert_send_sync(s),
        SqlPlan::Plan(logical_plan, stmt) => {
            assert_send_sync(logical_plan);
            assert_send_sync(stmt);
        }
        SqlPlan::Statement(stmt, raw) => {
            assert_send_sync(stmt);
            assert_send_sync(raw);
        }
    }
};

// SAFETY: Every field of every `SqlPlan` variant is verified `Send + Sync` above.
// Explicit impls prevent rustc from repeatedly traversing `datafusion_expr::LogicalPlan`
// and `sql::statements::statement::Statement` across generic protocol handlers.
unsafe impl Send for SqlPlan {}
unsafe impl Sync for SqlPlan {}

/// Install the default crypto provider for rustls process-wide. see:
///
///  https://docs.rs/rustls/latest/rustls/crypto/struct.CryptoProvider.html#using-the-per-process-default-cryptoprovider
///
/// for more information.
pub fn install_default_crypto_provider() -> Result<(), String> {
    rustls::crypto::CryptoProvider::install_default(rustls::crypto::aws_lc_rs::default_provider())
        .map_err(|ret| {
            format!(
                "CryptoProvider already installed as: {:?}, but providing {:?}",
                rustls::crypto::CryptoProvider::get_default(),
                ret
            )
        })
}
