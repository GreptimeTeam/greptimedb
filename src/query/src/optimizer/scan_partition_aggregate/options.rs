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

use datafusion_common::config::ConfigExtension;
use datafusion_common::extensions_options;

extensions_options! {
    /// Shared by initial scan assignment and the final aggregate rewrite.
    pub(crate) struct ScanPartitionAggregateOptions {
        /// Maximum independent aggregate streams to open; zero disables the rewrite.
        pub max_active: usize, default = 0
    }
}

impl ConfigExtension for ScanPartitionAggregateOptions {
    const PREFIX: &'static str = "scan_partition_aggregate";
}
