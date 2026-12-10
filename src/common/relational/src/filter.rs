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

//! Dialect-agnostic predicate IR for relational external-table pushdown.
//!
//! This module is deliberately free of any `datafusion-*` dependency: the
//! single DataFusion-coupled entry point is [`common_query::filter::translate`],
//! which produces this IR. The execution side renders it to dialect SQL.

use datatypes::prelude::{ConcreteDataType, Value};

/// A dialect-agnostic predicate, produced by the translator and consumed by the
/// dialect renderer.
///
/// `Cmp` and `In` carry the column type so the renderer can encode the literal
/// as a bound parameter without a second schema lookup.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlPred {
    And(Vec<SqlPred>),
    Or(Vec<SqlPred>),
    Cmp {
        column: String,
        data_type: ConcreteDataType,
        op: CmpOp,
        literal: Value,
    },
    IsNull(String),
    IsNotNull(String),
    In {
        column: String,
        data_type: ConcreteDataType,
        literals: Vec<Value>,
    },
}

/// Comparison operators supported by [`SqlPred::Cmp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}
