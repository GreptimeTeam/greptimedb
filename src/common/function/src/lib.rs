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

mod admin;
#[cfg(feature = "enterprise")]
mod backfill;
mod flush_flow;
mod macros;
mod permission;
mod system;
mod uddsketch_compat;

pub mod aggrs;
pub mod flow_admin_args;
pub mod function;
pub mod function_factory;
pub mod function_registry;
pub mod handlers;
pub mod helper;
pub mod scalars;
pub mod state;
pub mod utils;

// Public for `admin_fn` expansions in downstream crates; the module stays private.
#[doc(hidden)]
pub use permission::ensure_admin_privilege;
// Public so a downstream acceptance can resolve a flow-admin target through the very
// parser `ADMIN flow_backfill` resolves its argument with; the module stays private.
#[cfg(feature = "enterprise")]
#[doc(hidden)]
pub use backfill::parse_flow_name_arg;
