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
mod schema_export;
pub mod snapshot_storage;
pub(crate) mod sql;
mod storage_export;

use clap::Subcommand;
use client::DEFAULT_CATALOG_NAME;
use common_error::ext::BoxedError;
use common_telemetry::error;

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

/// Returns the schema in `available` whose name is exactly `schema`.
///
/// Names that differ only by case are reported as candidates instead of being
/// selected: a stored name identifies one schema, not a case-insensitive label.
pub(crate) fn select_schema<'a>(
    catalog: &str,
    schema: &str,
    available: &'a [String],
) -> Result<&'a String> {
    if let Some(name) = available.iter().find(|name| name.as_str() == schema) {
        return Ok(name);
    }
    let candidates: Vec<String> = available
        .iter()
        .filter(|name| name.eq_ignore_ascii_case(schema))
        .cloned()
        .collect();
    SchemaNotFoundSnafu {
        catalog,
        schema,
        candidates,
    }
    .fail()
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn test_select_schema_reports_case_variant_instead_of_selecting_it() {
        let available = vec!["Prod".to_string(), "prod".to_string()];

        for missing in ["PROD", "Missing"] {
            let error = select_schema("greptime", missing, &available)
                .unwrap_err()
                .to_string();
            assert!(error.contains(missing), "{error}");
            assert!(error.contains("greptime"), "{error}");
        }

        let error = select_schema("greptime", "PROD", &available)
            .unwrap_err()
            .to_string();
        assert!(error.contains("Prod, prod"), "{error}");

        let error = select_schema("greptime", "Missing", &available)
            .unwrap_err()
            .to_string();
        assert!(!error.contains("matches"), "{error}");
    }
}
