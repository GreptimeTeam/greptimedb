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

pub mod batcher;
mod bulk_insert;
pub mod delete;
pub mod error;
pub mod expr_helper;
pub mod flow;
pub mod insert;
pub mod metrics;
pub mod procedure;
pub mod region_req_factory;
pub(crate) mod relational;
pub mod req_convert;
pub mod request;
pub mod statement;
pub mod table;
#[cfg(any(test, feature = "testing"))]
pub mod test_util;
pub mod utils;
pub mod write_dispatcher;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "consumed by the write-queue record and admission layers"
    )
)]
pub(crate) mod write_queue;
pub(crate) mod write_request;
