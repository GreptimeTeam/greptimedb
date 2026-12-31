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

/// Canonical `query.*` options, each with the extra spellings that resolve to it.
///
/// One table feeds both [`canonical_query_option_name`] and
/// [`reported_query_options`], so an option the engine accepts cannot be
/// missing from `information_schema.session_variables`.
const QUERY_OPTIONS: &[(&str, &[&str])] = &[
    ("query.parallelism", &["query_parallelism"]),
    (
        "query.allow_query_fallback",
        &["query_fallback", "allow_query_fallback"],
    ),
    (
        "query.experimental_enable_factorized_join_agg",
        &["experimental_enable_factorized_join_agg"],
    ),
    ("query.enable_remote_dynamic_filter_pushdown", &[]),
    // The native PromQL route is gated on this per-request extension together with the
    // engine-wide `experimental_native_promql` option. Without this entry the snapshot
    // rejects it as an unknown `query.` option, which silently disables the route.
    // TODO(narthex-merge): drop the public alias once the native route is GA.
    ("query.experimental_native_promql", &[]),
    ("query.experimental_slice_agg_cache", &[]),
    ("query.experimental_enable_join_scan_bounds", &[]),
    ("query.experimental_time_range_join_chunk", &[]),
    ("query.experimental_group_key_bucket", &[]),
];

/// DataFusion optimizer options accepted as query options. Each one is part of the public
/// contract, so a DataFusion upgrade that renames or drops one must keep accepting it here.
const DATAFUSION_OPTIMIZER_OPTIONS: &[&str] = &[
    "datafusion.optimizer.enable_dynamic_filter_pushdown",
    "datafusion.optimizer.enable_join_dynamic_filter_pushdown",
    "datafusion.optimizer.enable_topk_dynamic_filter_pushdown",
    "datafusion.optimizer.enable_aggregate_dynamic_filter_pushdown",
    "datafusion.optimizer.filter_null_join_keys",
];

/// Returns a canonical query option alias or a supported DataFusion optimizer option name.
pub fn canonical_query_option_name(key: &str) -> Option<String> {
    let key = key.to_ascii_lowercase();
    if key == "datafusion.explain.show_statistics"
        || DATAFUSION_OPTIMIZER_OPTIONS.contains(&key.as_str())
    {
        return Some(key);
    }
    QUERY_OPTIONS
        .iter()
        .find(|(canonical, aliases)| *canonical == key || aliases.contains(&key.as_str()))
        .map(|(canonical, _)| canonical.to_string())
}

/// The query options `information_schema.session_variables` reports, in the
/// order it reports them.
pub fn reported_query_options() -> impl Iterator<Item = &'static str> {
    QUERY_OPTIONS.iter().map(|(canonical, _)| *canonical)
}

/// Returns whether a query option is consumed solely on the Frontend and must be
/// stripped from outgoing wire [`api::v1::QueryContext::extensions`] and
/// [`crate::context::QueryContext::remote_extensions`].
///
/// Rolling upgrades follow `metasrv -> datanode -> frontend`, so a Datanode is
/// never older than the calling Frontend. These options are stripped because Flow
/// metadata persists extensions, and an older version would reject an unknown
/// option name after a downgrade.
pub fn is_frontend_only_query_option(key: &str) -> bool {
    key.eq_ignore_ascii_case("query.experimental_enable_join_scan_bounds")
        || key.eq_ignore_ascii_case("datafusion.explain.show_statistics")
}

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
    fn experimental_join_options_are_reported_and_parse_booleans() {
        for option in [
            "query.experimental_time_range_join_chunk",
            "query.experimental_group_key_bucket",
        ] {
            assert!(reported_query_options().any(|reported| reported == option));
            assert_eq!(
                Some((option.to_string(), "true".to_string())),
                parse_query_option(option, "TRUE", MAX_PUBLIC_PARALLELISM).unwrap()
            );
            assert_eq!(
                Some((option.to_string(), "false".to_string())),
                parse_query_option(option, "false", MAX_PUBLIC_PARALLELISM).unwrap()
            );
        }
    }

    #[test]
    fn only_listed_datafusion_optimizer_options_are_accepted() {
        assert_eq!(
            Some((
                "datafusion.optimizer.enable_topk_dynamic_filter_pushdown".to_string(),
                "false".to_string()
            )),
            parse_query_option(
                "DATAFUSION.OPTIMIZER.ENABLE_TOPK_DYNAMIC_FILTER_PUSHDOWN",
                "FALSE",
                MAX_PUBLIC_PARALLELISM
            )
            .unwrap()
        );
        assert!(
            parse_query_option(
                "datafusion.optimizer.max_passes",
                "7",
                MAX_PUBLIC_PARALLELISM
            )
            .is_err()
        );
        assert!(
            parse_query_option(
                "datafusion.optimizer.join_reordering",
                "false",
                MAX_PUBLIC_PARALLELISM
            )
            .is_err()
        );
    }
}
