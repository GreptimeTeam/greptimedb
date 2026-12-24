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

use std::time::Duration;

use common_telemetry::info;
use snafu::ResultExt;
use sqlx::{MySql, Pool, Row};

use super::wait::wait_condition_fn;
use crate::error;

/// Procedure outcomes used to validate repartition metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcedureTerminalState {
    Done,
    Failed,
}

/// Returns the terminal outcome reported by `admin procedure_state`, if any.
pub fn parse_procedure_terminal_state(output: &str) -> Option<ProcedureTerminalState> {
    let state: serde_json::Value = serde_json::from_str(output).ok()?;
    match state.get("status")?.as_str()? {
        "Done" => Some(ProcedureTerminalState::Done),
        "Failed" => Some(ProcedureTerminalState::Failed),
        _ => None,
    }
}

/// Fetches the state of a procedure.
pub async fn procedure_state(e: &Pool<MySql>, procedure_id: &str) -> String {
    let sql = format!("admin procedure_state(\"{procedure_id}\");");
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .fetch_one(e)
        .await
        .context(error::ExecuteQuerySnafu { sql })
        .unwrap();
    result.try_get(0).unwrap()
}

/// Waits for a procedure to finish within a specified timeout period.
pub async fn wait_for_procedure_finish(
    greptime: &Pool<MySql>,
    timeout: Duration,
    procedure_id: String,
) {
    wait_condition_fn(
        timeout,
        || {
            let greptime = greptime.clone();
            let procedure_id = procedure_id.clone();
            Box::pin(async move { procedure_state(&greptime, &procedure_id).await })
        },
        |output| {
            info!("Procedure({procedure_id}) state: {:?}", output);
            output.to_lowercase().contains("done")
        },
        Duration::from_secs(5),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_terminal_status() {
        assert_eq!(
            parse_procedure_terminal_state(r#"{"status":"Done"}"#),
            Some(ProcedureTerminalState::Done)
        );
        assert_eq!(
            parse_procedure_terminal_state(r#"{"status":"Failed","error":"expected Done"}"#),
            Some(ProcedureTerminalState::Failed)
        );
    }

    #[test]
    fn test_nonterminal_status_with_error() {
        for status in [
            "Running",
            "Retrying",
            "PrepareRollback",
            "RollingBack",
            "Poisoned",
        ] {
            let output =
                serde_json::json!({"status": status, "error": "Failed to execute procedure"});
            assert_eq!(
                parse_procedure_terminal_state(&output.to_string()),
                None,
                "{status}"
            );
        }
    }

    #[test]
    fn test_unrecognized_procedure_state() {
        for output in [
            r#"{"status":"done"}"#,
            r#"{"status":"NotDone"}"#,
            r#"{"nested":{"status":"Done"}}"#,
            r#"{"status":["Failed"]}"#,
            r#"{"status":"Done""#,
        ] {
            assert_eq!(parse_procedure_terminal_state(output), None, "{output}");
        }
    }
}
