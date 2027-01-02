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

mod kv_backend;
mod partition_manager;

pub use crate::test_util::kv_backend::prepare_mocked_backend;
pub use crate::test_util::partition_manager::{create_partition_rule_manager, new_test_table_info};

#[cfg(test)]
pub(crate) use self::partition_manager::{
    create_partition_rule_manager_with_leaders, test_new_partition_info_cache,
    test_new_table_route_cache,
};
