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

mod export;
pub mod export_v2;
mod import;
pub mod import_v2;
pub(crate) mod path;
pub(crate) mod progress;
mod schema_diff;
mod schema_export;
pub mod snapshot_storage;
pub(crate) mod sql;
mod storage_export;

use clap::Subcommand;
use client::DEFAULT_CATALOG_NAME;
use common_error::ext::BoxedError;
use common_telemetry::error;

use common_telemetry::warn;

use crate::Tool;
use crate::data::export::ExportCommand;
use crate::data::export_v2::ExportV2Command;
use crate::data::import::ImportCommand;
use crate::data::import_v2::ImportV2Command;
use crate::error::{Result, SchemaNotFoundSnafu};

pub(crate) const COPY_PATH_PLACEHOLDER: &str = "<PATH/TO/FILES>";

/// Command for data operations including exporting data from and importing data into GreptimeDB.
#[derive(Subcommand)]
pub enum DataCommand {
    /// Export data (V1 - legacy).
    Export(ExportCommand),
    /// Import data (V1 - legacy).
    Import(ImportCommand),
    /// Export V2 - JSON-based schema export with manifest support.
    #[clap(subcommand)]
    ExportV2(ExportV2Command),
    /// Import V2 - Import from V2 snapshot.
    ImportV2(ImportV2Command),
}

impl DataCommand {
    pub async fn build(&self) -> std::result::Result<Box<dyn Tool>, BoxedError> {
        match self {
            DataCommand::Export(cmd) => cmd.build().await,
            DataCommand::Import(cmd) => cmd.build().await,
            DataCommand::ExportV2(cmd) => cmd.build().await,
            DataCommand::ImportV2(cmd) => cmd.build().await,
        }
    }
}

pub(crate) fn default_database() -> String {
    format!("{DEFAULT_CATALOG_NAME}-*")
}

fn collect_schema_job_results(
    catalog: &str,
    schemas: &[String],
    results: Vec<Result<()>>,
    operation: &str,
) -> Result<()> {
    for (schema, result) in schemas.iter().zip(&results) {
        if let Err(error) = result {
            error!(error; "Failed to {operation} {catalog}.{schema}");
        }
    }
    for result in results {
        result?;
    }
    Ok(())
}

/// Resolves a user-requested schema name against the names the target stores.
///
/// An exact stored name wins silently. Otherwise a *unique* case-insensitive
/// match is accepted for compatibility with the pre-exact CLI and returned with
/// the warning to log, which names both spellings. Several such matches are
/// ambiguous: they are returned as candidates for the caller's "not found"
/// error, so no work starts on a guess. `legacy_equal` is the comparator the
/// calling surface used before schema names became exact.
pub(crate) fn resolve_requested_schema<'a, F>(
    schema: &str,
    available: &'a [String],
    legacy_equal: F,
) -> std::result::Result<(&'a String, Option<String>), Vec<String>>
where
    F: Fn(&str, &str) -> bool,
{
    if let Some(name) = available.iter().find(|name| name.as_str() == schema) {
        return Ok((name, None));
    }

    let mut legacy_matches = available
        .iter()
        .filter(|name| legacy_equal(name.as_str(), schema));
    let Some(name) = legacy_matches.next() else {
        return Err(Vec::new());
    };
    let mut candidates = vec![name.clone()];
    candidates.extend(legacy_matches.cloned());
    if candidates.len() > 1 {
        return Err(candidates);
    }

    Ok((
        name,
        Some(format!(
            "Schema '{schema}' not found; using the stored schema '{name}' (legacy case-insensitive match)",
        )),
    ))
}

/// Returns the schema in `available` that `schema` refers to, warning when the
/// reference came from the legacy case-insensitive match. Nothing is folded for
/// identity: the returned name is always the stored spelling.
pub(crate) fn select_schema<'a>(
    catalog: &str,
    schema: &str,
    available: &'a [String],
) -> Result<&'a String> {
    match resolve_requested_schema(schema, available, |stored, requested| {
        stored.to_lowercase() == requested.to_lowercase()
    }) {
        Ok((name, legacy_warning)) => {
            if let Some(warning) = legacy_warning {
                warn!("{warning}");
            }
            Ok(name)
        }
        Err(candidates) => SchemaNotFoundSnafu {
            catalog,
            schema,
            candidates,
        }
        .fail(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The comparator the v1 CLI used while it folded schema names.
    fn legacy_case_comparator(stored: &str, requested: &str) -> bool {
        stored.to_lowercase() == requested.to_lowercase()
    }

    #[test]
    fn test_select_schema_matches_exactly() {
        let available = vec!["Prod".to_string(), "prod".to_string()];

        assert_eq!(
            "Prod",
            select_schema("greptime", "Prod", &available).unwrap()
        );
        assert_eq!(
            "prod",
            select_schema("greptime", "prod", &available).unwrap()
        );
    }

    #[test]
    fn test_resolve_requested_schema_prefers_the_exact_name_without_warning() {
        let available = vec!["Prod".to_string(), "prod".to_string()];

        let (name, warning) =
            resolve_requested_schema("Prod", &available, legacy_case_comparator).unwrap();

        assert_eq!("Prod", name);
        assert_eq!(None, warning);
    }

    #[test]
    fn test_resolve_requested_schema_accepts_a_unique_legacy_match_with_warning() {
        let available = vec!["prod".to_string()];

        let (name, warning) =
            resolve_requested_schema("PROD", &available, legacy_case_comparator).unwrap();

        assert_eq!("prod", name);
        let warning = warning.expect("a legacy match must be reported");
        assert!(warning.contains("PROD"), "{warning}");
        assert!(warning.contains("'prod'"), "{warning}");
    }

    #[test]
    fn test_resolve_requested_schema_rejects_an_ambiguous_legacy_match() {
        let available = vec!["Prod".to_string(), "prod".to_string()];

        let candidates =
            resolve_requested_schema("PROD", &available, legacy_case_comparator).unwrap_err();

        assert_eq!(vec!["Prod".to_string(), "prod".to_string()], candidates);
    }

    #[test]
    fn test_select_schema_errors_on_an_ambiguous_legacy_match() {
        let available = vec!["Prod".to_string(), "prod".to_string()];

        let error = select_schema("greptime", "PROD", &available)
            .unwrap_err()
            .to_string();

        assert!(error.contains("PROD"), "{error}");
        assert!(error.contains("Prod, prod"), "{error}");
    }

    #[test]
    fn test_select_schema_reports_a_missing_name_without_candidates() {
        let available = vec!["Prod".to_string(), "prod".to_string()];

        let error = select_schema("greptime", "Missing", &available)
            .unwrap_err()
            .to_string();

        assert!(error.contains("Missing"), "{error}");
        assert!(!error.contains("matches"), "{error}");
    }
}
