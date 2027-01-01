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

pub mod json_get;
mod json_get_rewriter;
mod json_is;
mod json_object;
mod json_object_keys;
mod json_path_exists;
mod json_path_match;
mod json_path_query;
mod json_to_string;
mod parse_json;

use json_get::{JsonGetBool, JsonGetFloat, JsonGetInt, JsonGetObject, JsonGetString};
use json_get_rewriter::JsonGetRewriter;
use json_is::{
    JsonIsArray, JsonIsBool, JsonIsFloat, JsonIsInt, JsonIsNull, JsonIsObject, JsonIsString,
};
pub use json_path_query::{JsonPathCheck, JsonPathFilter, projected_json_path_members};
use json_path_query::{JsonPathQuery, TzFunction};
use json_to_string::JsonToStringFunction;
use parse_json::ParseJsonFunction;

use crate::function_registry::FunctionRegistry;
use crate::scalars::json::json_get::JsonGetWithType;

/// SQL function whose list result is expanded into rows by the SQL expression planner.
pub const JSON_PATH_QUERY: &str = "json_path_query";
/// Session-timezone-aware variant with the same row expansion semantics.
pub const JSON_PATH_QUERY_TZ: &str = "json_path_query_tz";

pub(crate) struct JsonFunction;

impl JsonFunction {
    pub fn register(registry: &FunctionRegistry) {
        registry.register_scalar(JsonToStringFunction::default());
        registry.register_scalar(ParseJsonFunction::default());

        registry.register_scalar(JsonGetInt::default());
        registry.register_scalar(JsonGetFloat::default());
        registry.register_scalar(JsonGetString::default());
        registry.register_scalar(JsonGetBool::default());
        registry.register_scalar(JsonGetObject::default());
        registry.register_scalar(JsonGetWithType::default());

        registry.register_scalar(JsonIsNull::default());
        registry.register_scalar(JsonIsInt::default());
        registry.register_scalar(JsonIsFloat::default());
        registry.register_scalar(JsonIsString::default());
        registry.register_scalar(JsonIsBool::default());
        registry.register_scalar(JsonIsArray::default());
        registry.register_scalar(JsonIsObject::default());

        registry.register_scalar(json_object::JsonObjectFunction::default());
        registry.register_scalar(json_object_keys::JsonObjectKeysFunction::default());
        registry.register_scalar(json_path_exists::JsonPathExistsFunction::default());
        registry.register_scalar(json_path_match::JsonPathMatchFunction::default());
        registry.register_scalar(JsonPathQuery::Array);
        registry.register_scalar(JsonPathQuery::First);
        registry.register_scalar(json_path_query::JsonPathRows);
        for function in [
            TzFunction::Query(JsonPathQuery::Array),
            TzFunction::Query(JsonPathQuery::First),
            TzFunction::Rows,
            TzFunction::Check(JsonPathCheck::Exists),
            TzFunction::Check(JsonPathCheck::Match),
        ] {
            registry.register_scalar(function);
        }

        registry.register_function_rewrite(JsonGetRewriter);
    }
}
