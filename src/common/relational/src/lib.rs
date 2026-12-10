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

//! Shared, engine-agnostic mapping between a remote relational database's
//! column types and GreptimeDB [`datatypes::prelude::ConcreteDataType`]s, plus
//! the dialect-agnostic predicate IR for filter pushdown.

pub mod convert;
pub mod filter;

pub use convert::{MySqlType, from_mysql_type_name};
