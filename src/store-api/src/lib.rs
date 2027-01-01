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

//! Storage related APIs

pub mod cache_inspect;
pub mod codec;
pub mod compaction_progress;
pub mod compaction_task;
pub mod data_source;
pub mod index_snapshot;
mod inspect;
pub mod logstore;
pub mod memory_pool;
pub mod metadata;
pub mod metric_engine_consts;
pub mod metrics;
pub mod mito_engine_options;
pub mod path_utils;
pub mod region_engine;
pub mod region_info;
pub mod region_request;
pub mod sketch;
pub mod sst_entry;
pub mod storage;

pub type ManifestVersion = u64;
pub const MIN_VERSION: u64 = 0;
pub const MAX_VERSION: u64 = u64::MAX;

/// Returns whether `value` is false, for `skip_serializing_if` on a flag that defaults to false.
pub fn is_false(value: &bool) -> bool {
    !*value
}
