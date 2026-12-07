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

//! Values for the MySQL system variables that GreptimeDB reports but does not
//! actually implement.
//!
//! Two consumers need the same numbers: the MySQL protocol layer, which answers
//! `@@name` and `SHOW VARIABLES`, and `information_schema.session_variables`,
//! which reports a session as rows. Keeping the definitions here rather than in
//! either consumer is what lets them agree: `catalog` cannot depend on `servers`
//! (the dependency runs the other way), and duplicating the table in both would
//! let the two drift apart.

/// The `sql_mode` GreptimeDB reports.
///
/// GreptimeDB does not implement MySQL's strict-mode semantics; this string
/// exists so that clients which probe `sql_mode` to decide how to build their
/// statements get a plausible, stable answer.
pub const SQL_MODE: &str = "ONLY_FULL_GROUP_BY STRICT_TRANS_TABLES NO_ZERO_IN_DATE NO_ZERO_DATE ERROR_FOR_DIVISION_BY_ZERO NO_ENGINE_SUBSTITUTION";

/// One variable this module defines.
///
/// A single list is what keeps the table and the protocol from drifting: both
/// [`compatibility_variables`] and [`value_of`] read it, so a variable cannot be
/// reported by one and not the other.
struct Definition {
    /// The name `information_schema.session_variables` reports.
    canonical: &'static str,
    /// The value both the table and the protocol report.
    value: &'static str,
    /// Extra spellings that resolve to the same variable, beyond the
    /// case-insensitive match on `canonical` and the optional `session.` scope
    /// prefix that [`value_of`] strips. The table reports one row per
    /// variable, so it ignores these.
    aliases: &'static [&'static str],
}

const VERSION_COMMENT: &str = common_version::product_name();

const DEFINITIONS: &[Definition] = &[
    Definition {
        canonical: "transaction_isolation",
        value: "REPEATABLE-READ",
        // `tx_isolation` is the pre-5.7.20 spelling of the same variable.
        aliases: &["tx_isolation"],
    },
    Definition {
        canonical: "transaction_read_only",
        value: "0",
        aliases: &[],
    },
    Definition {
        canonical: "max_allowed_packet",
        value: "134217728",
        aliases: &[],
    },
    Definition {
        canonical: "interactive_timeout",
        value: "31536000",
        aliases: &[],
    },
    Definition {
        canonical: "wait_timeout",
        value: "31536000",
        aliases: &[],
    },
    Definition {
        canonical: "net_write_timeout",
        value: "31536000",
        aliases: &[],
    },
    Definition {
        canonical: "sql_mode",
        value: SQL_MODE,
        aliases: &[],
    },
    Definition {
        canonical: "version_comment",
        value: VERSION_COMMENT,
        aliases: &[],
    },
];

/// Every variable this module defines, as `(name, value)` pairs in the order
/// `information_schema.session_variables` reports them.
pub fn compatibility_variables() -> impl Iterator<Item = (&'static str, &'static str)> {
    DEFINITIONS
        .iter()
        .map(|definition| (definition.canonical, definition.value))
}

/// Resolves a MySQL variable name to the value GreptimeDB reports for it.
///
/// Matches case-insensitively and ignores a `session.` scope prefix, so
/// `SESSION.WAIT_TIMEOUT`, `session.wait_timeout` and `wait_timeout` are the
/// same variable, and also accepts the aliases MySQL clients send (the
/// pre-5.7.20 `tx_isolation` spelling of `transaction_isolation`).
///
/// Returns `None` for names this module does not define, leaving the caller to
/// decide what an unknown variable means.
pub fn value_of(name: &str) -> Option<&'static str> {
    let normalized = normalize_name(name);
    DEFINITIONS
        .iter()
        .find(|definition| {
            definition.canonical == normalized || definition.aliases.contains(&normalized.as_str())
        })
        .map(|definition| definition.value)
}

/// Lowercases a variable name and drops a leading `session.` scope prefix.
fn normalize_name(name: &str) -> String {
    let lower = name.trim().to_ascii_lowercase();
    match lower.strip_prefix("session.") {
        Some(unscoped) => unscoped.to_string(),
        None => lower,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_every_reported_variable_resolves() {
        for (canonical, expected) in compatibility_variables() {
            assert_eq!(Some(expected), value_of(canonical), "{canonical}");
        }
    }

    #[test]
    fn test_session_prefixed_aliases_resolve() {
        for canonical in ["transaction_isolation", "transaction_read_only", "sql_mode"] {
            assert!(
                value_of(&format!("session.{canonical}")).is_some(),
                "session.{canonical}"
            );
        }
    }

    #[test]
    fn test_tx_isolation_alias() {
        // The old spelling is not a `session.` alias of a canonical name, so it
        // needs its own entry.
        assert_eq!(Some("REPEATABLE-READ"), value_of("tx_isolation"));
        assert_eq!(Some("REPEATABLE-READ"), value_of("session.tx_isolation"));
    }

    #[test]
    fn test_uppercase_names_resolve() {
        // `SHOW VARIABLES LIKE` keeps the spelling the client sent.
        assert_eq!(Some("31536000"), value_of("WAIT_TIMEOUT"));
        assert_eq!(Some("31536000"), value_of("SESSION.WAIT_TIMEOUT"));
        assert_eq!(Some(SQL_MODE), value_of("SQL_MODE"));
    }

    #[test]
    fn test_unknown_variable_has_no_value() {
        assert_eq!(None, value_of("some_unsupported_var"));
        assert_eq!(None, value_of(""));
    }

    /// Guards the single-source-of-truth property: every alias must resolve to
    /// the same value as the canonical name it is attached to.
    #[test]
    fn test_aliases_agree_with_their_canonical_name() {
        for definition in DEFINITIONS {
            for alias in definition.aliases {
                assert_eq!(
                    Some(definition.value),
                    value_of(alias),
                    "{alias} should resolve like {}",
                    definition.canonical
                );
            }
        }
    }
}
