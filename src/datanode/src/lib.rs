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

#![recursion_limit = "256"]

pub mod alive_keeper;
pub mod config;
pub mod datanode;
pub mod error;
pub mod event_listener;
mod greptimedb_telemetry;
pub mod heartbeat;
#[cfg(test)]
mod join_selection_poc_test;
pub mod metrics;
mod partition_expr_fetcher;
pub mod query_stream;
pub mod region_query;
pub mod region_server;
pub mod service;
pub mod store;
#[cfg(any(test, feature = "testing"))]
pub mod tests;
pub mod utils;
