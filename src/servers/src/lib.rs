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

#![cfg_attr(debug_assertions, recursion_limit = "256")]

pub mod configurator;
pub(crate) mod elasticsearch;
pub mod grpc;
pub mod http;
pub mod metrics;
pub mod mysql;
pub mod postgres;

// Preserve the public paths used by protocol consumers.
pub use servers_api::{
    SqlPlan, addrs, batcher, error, exemplar, influxdb, install_default_crypto_provider,
    interceptor, metrics_handler, opentsdb, otel_arrow, otlp, prom_remote_write, prom_store,
    prometheus, prometheus_handler, query_handler, repeated_field, request_memory_limiter,
    request_memory_metrics, semantic, server, tls,
};
use servers_api::{hint_headers, pipeline};

// Used by the exported add_service! macro through $crate::tower.
#[doc(hidden)]
pub use tower;
