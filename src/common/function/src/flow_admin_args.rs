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
//!
//! A flow-admin function chooses the wire form its own arguments need, and says so
//! where it builds the call: [`AdminArgs::Legacy`] travels in `AdminFlow.args` as the
//! plain strings the function wrote, and [`AdminArgs::Typed`] travels in
//! `AdminFlow.args_v2`, where every position is either a value or an explicit `NULL`.
//! A function whose arguments cannot be told apart in the string form — an omitted
//! argument against an explicit `NULL` — asks for the typed form; every other
//! function keeps the string form, where an argument is exactly the text it wrote and
//! a string is never read as something else.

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

/// The arguments of one flow-admin call, in the wire form its function uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminArgs {
    /// The string form (`AdminFlow.args`): each argument is exactly the text the
    /// function wrote, and the form has no way to state `NULL`.
    Legacy(Vec<String>),
    /// The typed form (`AdminFlow.args_v2`): a value or an explicit `NULL` at every
    /// position, so an argument the caller omitted is simply absent.
    Typed(Vec<AdminArg>),
}

#[cfg(test)]
mod tests {
    use super::{AdminArg, AdminArgs};

    #[test]
    fn a_value_keeps_its_own_text_and_null_has_none() {
        // No string means anything but itself.
        for value in ["", "-1000", "n:", "v:", "null", "NULL"] {
            assert_eq!(AdminArg::Value(value.to_string()), AdminArg::value(value));
            assert_eq!(Some(value), AdminArg::value(value).as_value());
        }
        assert_eq!(None, AdminArg::Null.as_value());
        assert_ne!(
            AdminArgs::Typed(vec![AdminArg::value("")]),
            AdminArgs::Typed(vec![AdminArg::Null])
        );
    }
}
