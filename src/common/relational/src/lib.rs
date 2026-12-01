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
//! column types and GreptimeDB [`datatypes::prelude::ConcreteDataType`]s.
//!
//! The relational (external table) subsystem reads the same remote column in
//! two different representations: `INFORMATION_SCHEMA.COLUMNS` reports a
//! `DATA_TYPE` string with precision/scale/fsp, while the wire protocol reports
//! a numeric `ColumnType` plus column flags. Keeping the two mappings in the
//! crates that consume those representations (respectively `operator` and
//! `relational-engine`) would let them drift apart. This crate owns the single
//! canonical intermediate form ([`convert::MySqlType`]) and the decision table
//! that maps it to a GreptimeDB type, so table creation and scan validation
//! always agree.

pub mod convert;

pub use convert::{MySqlType, from_mysql_type_name};
