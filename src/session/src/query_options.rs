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

use crate::session_config::{Error, InvalidConfigValueSnafu};

/// Returns a canonical query option alias or a DataFusion optimizer option name.
pub fn canonical_query_option_name(key: &str) -> Option<String> {
    let key = key.to_ascii_lowercase();
    match key.as_str() {
        "query_parallelism" | "query.parallelism" => Some("query.parallelism".to_string()),
        "query_fallback" | "allow_query_fallback" | "query.allow_query_fallback" => {
            Some("query.allow_query_fallback".to_string())
        }
        "experimental_enable_factorized_join_agg"
        | "query.experimental_enable_factorized_join_agg" => {
            Some("query.experimental_enable_factorized_join_agg".to_string())
        }
        "query.enable_remote_dynamic_filter_pushdown" => {
            Some("query.enable_remote_dynamic_filter_pushdown".to_string())
        }
        // The native PromQL route is gated on this per-request extension together with the
        // engine-wide `experimental_native_promql` option. Without this arm the snapshot
        // rejects it as an unknown `query.` option, which silently disables the route.
        // TODO(narthex-merge): drop the public alias once the native route is GA.
        "query.experimental_native_promql" => Some("query.experimental_native_promql".to_string()),
        _ if key.starts_with("datafusion.optimizer.") => Some(key),
        _ => None,
    }
}

/// The query options `information_schema.session_variables` reports, in the
/// order it reports them.
///
/// Kept next to [`canonical_query_option_name`] so the two cannot drift: the
/// table produces a row by resolving each name through that function, and an
/// option missing from this list is absent from the table rather than reported
/// with its default.
pub const REPORTED_QUERY_OPTIONS: &[&str] = &[
    "query.parallelism",
    "query.allow_query_fallback",
    "query.enable_remote_dynamic_filter_pushdown",
    "query.experimental_native_promql",
];

/// Maximum query parallelism accepted through public query-option inputs.
pub const MAX_PUBLIC_PARALLELISM: u16 = 1024;

/// Validate a query option, returning its canonical name and normalized value.
pub fn parse_query_option(
    key: &str,
    value: &str,
    max_parallelism: u16,
) -> Result<Option<(String, String)>, Error> {
    let key_lower = key.to_ascii_lowercase();
    let canonical = match canonical_query_option_name(key) {
        Some(name) => name,
        None if key_lower.starts_with("query.") || key_lower.starts_with("datafusion.") => {
            return InvalidConfigValueSnafu {
                name: key,
                value,
                hint: "Unknown or unsupported query option",
            }
            .fail();
        }
        None => return Ok(None),
    };

    let normalized = if canonical == "query.parallelism" {
        match value.parse::<u16>() {
            Ok(n) if (1..=max_parallelism).contains(&n) => n.to_string(),
            _ => {
                return InvalidConfigValueSnafu {
                    name: key,
                    value,
                    hint: format!("query.parallelism must be between 1 and {max_parallelism}"),
                }
                .fail();
            }
        }
    } else if canonical.starts_with("query.") {
        match value.to_ascii_lowercase().as_str() {
            "true" => "true".to_string(),
            "false" => "false".to_string(),
            _ => {
                return InvalidConfigValueSnafu {
                    name: key,
                    value,
                    hint: "Expected true or false",
                }
                .fail();
            }
        }
    } else {
        let mut options = datafusion_common::config::ConfigOptions::default();
        let set_result = options.set(&canonical, value).or_else(|error| {
            if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
                options.set(&canonical, &value.to_ascii_lowercase())
            } else {
                Err(error)
            }
        });
        if let Err(error) = set_result {
            return InvalidConfigValueSnafu {
                name: key,
                value,
                hint: error.to_string(),
            }
            .fail();
        }
        match options
            .entries()
            .into_iter()
            .find(|entry| entry.key == canonical)
            .and_then(|entry| entry.value)
        {
            Some(value) => value,
            None => {
                return InvalidConfigValueSnafu {
                    name: key,
                    value,
                    hint: "No matching DataFusion configuration entry",
                }
                .fail();
            }
        }
    };
    Ok(Some((canonical, normalized)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_every_reported_query_option_resolves() {
        for name in REPORTED_QUERY_OPTIONS {
            assert_eq!(
                Some(name.to_string()),
                canonical_query_option_name(name),
                "{name}"
            );
        }
    }
}
