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

//! The arguments of the generic flow-admin route.

/// One argument of a flow-admin call, after the route has decoded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminArg {
    /// A value argument: exactly the text the function's own argument carried.
    Value(String),
    /// SQL `NULL` at this position.
    Null,
}

impl AdminArg {
    /// A value argument.
    pub fn value(value: impl Into<String>) -> Self {
        Self::Value(value.into())
    }

    /// The value of this argument, or `None` for `NULL`.
    pub fn as_value(&self) -> Option<&str> {
        match self {
            Self::Value(value) => Some(value),
            Self::Null => None,
        }
    }
}
