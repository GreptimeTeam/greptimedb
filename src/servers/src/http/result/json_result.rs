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

use std::collections::BTreeMap;

use axum::Json;
use axum::http::{HeaderValue, header};
use axum::response::{IntoResponse, Response};
use common_error::status_code::StatusCode;
use common_query::Output;
use mime_guess::mime;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};

use crate::http::header::{GREPTIME_DB_HEADER_EXECUTION_TIME, GREPTIME_DB_HEADER_FORMAT};
use crate::http::result::error_result::ErrorResponse;
use crate::http::{GreptimeQueryOutput, HttpRecordsOutput, HttpResponse, ResponseFormat, handler};

/// The json format here is different from the default json output of `GreptimedbV1` result.
/// `JsonResponse` is intended to make it easier for user to consume data.
#[derive(Serialize, Deserialize, Debug)]
pub struct JsonResponse {
    output: Vec<GreptimeQueryOutput>,
    execution_time_ms: u64,
}

impl JsonResponse {
    pub async fn from_output(outputs: Vec<crate::error::Result<Output>>) -> HttpResponse {
        match handler::from_output(outputs).await {
            Err(err) => HttpResponse::Error(err),
            Ok((output, _)) => {
                if output.len() > 1 {
                    HttpResponse::Error(ErrorResponse::from_error_message(
                        StatusCode::InvalidArguments,
                        "cannot output multi-statements result in json format".to_string(),
                    ))
                } else {
                    HttpResponse::Json(JsonResponse {
                        output,
                        execution_time_ms: 0,
                    })
                }
            }
        }
    }

    pub fn output(&self) -> &[GreptimeQueryOutput] {
        &self.output
    }

    pub fn with_execution_time(mut self, execution_time: u64) -> Self {
        self.execution_time_ms = execution_time;
        self
    }
}

#[derive(Serialize)]
struct RecordsPayload {
    data: JsonRows,
    execution_time_ms: u64,
}

#[derive(Default)]
struct JsonRows {
    columns: BTreeMap<String, usize>,
    rows: Vec<Vec<Value>>,
}

impl From<HttpRecordsOutput> for JsonRows {
    fn from(records: HttpRecordsOutput) -> Self {
        let mut rows = records.rows;
        if rows.is_empty() {
            return Self::default();
        }

        // Match serde_json::Map's key order and last-value-wins behavior once
        // per schema. Release shadowed values before allocating the response.
        let mut columns = BTreeMap::new();
        for (index, column) in records.schema.column_schemas.into_iter().enumerate() {
            if let Some(previous) = columns.insert(column.name, index) {
                for row in &mut rows {
                    row[previous] = Value::Null;
                }
            }
        }
        Self { columns, rows }
    }
}

impl Serialize for JsonRows {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.rows.iter().map(|values| JsonRow {
            columns: &self.columns,
            values,
        }))
    }
}

struct JsonRow<'a> {
    columns: &'a BTreeMap<String, usize>,
    values: &'a [Value],
}

impl Serialize for JsonRow<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(
            self.columns
                .iter()
                .map(|(name, &i)| (name, &self.values[i])),
        )
    }
}

impl IntoResponse for JsonResponse {
    fn into_response(mut self) -> Response {
        debug_assert!(
            self.output.len() <= 1,
            "self.output has extra elements: {}",
            self.output.len()
        );

        let execution_time = self.execution_time_ms;
        let payload = match self.output.pop() {
            None => String::default().into_response(),
            Some(GreptimeQueryOutput::AffectedRows(n)) => json!({
                "data": [],
                "affected_rows": n,
                "execution_time_ms": execution_time,
            })
            .to_string()
            .into_response(),
            Some(GreptimeQueryOutput::Records(records)) => Json(RecordsPayload {
                data: records.into(),
                execution_time_ms: execution_time,
            })
            .into_response(),
        };

        (
            [
                (
                    header::CONTENT_TYPE,
                    HeaderValue::from_static(mime::APPLICATION_JSON.as_ref()),
                ),
                (
                    GREPTIME_DB_HEADER_FORMAT.clone(),
                    HeaderValue::from_static(ResponseFormat::Json.as_str()),
                ),
                (
                    GREPTIME_DB_HEADER_EXECUTION_TIME.clone(),
                    HeaderValue::from(execution_time),
                ),
            ],
            payload,
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;

    use super::*;

    #[tokio::test]
    async fn test_records_response_column_order_and_width() {
        for (rows, expected) in [
            (json!([]), r#"{"data":[],"execution_time_ms":0}"#),
            (
                json!([[1, 2, 3, 4], [5, 6, null]]),
                r#"{"data":[{"a":2,"z":3},{"a":6,"z":null}],"execution_time_ms":0}"#,
            ),
        ] {
            let response: JsonResponse = serde_json::from_value(json!({
                "output": [{"records": {
                    "schema": {"column_schemas": [
                        {"name": "z", "data_type": "Int64"},
                        {"name": "a", "data_type": "Int64"},
                        {"name": "z", "data_type": "Int64"}
                    ]},
                    "rows": rows
                }}],
                "execution_time_ms": 0
            }))
            .unwrap();
            let body = to_bytes(response.into_response().into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(body.as_ref(), expected.as_bytes());
        }
    }

    #[tokio::test]
    async fn test_records_response_preserves_values_and_duplicate_columns() {
        let response: JsonResponse = serde_json::from_value(json!({
            "output": [{"records": {
                "schema": {"column_schemas": [
                    {"name": "duplicate", "data_type": "String"},
                    {"name": "nested", "data_type": "Json"},
                    {"name": "duplicate", "data_type": "String"},
                    {"name": "escaped\"column", "data_type": "String"}
                ]},
                "rows": [
                    ["discarded", {"array": [null, true, "中文"]}, "last", "line\n\\\""],
                    ["discarded", [1, {"key": "value"}], null, ""]
                ]
            }}],
            "execution_time_ms": 7
        }))
        .unwrap();

        let response = response.into_response();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[&GREPTIME_DB_HEADER_FORMAT], "json");
        assert_eq!(response.headers()[&GREPTIME_DB_HEADER_EXECUTION_TIME], "7");
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({
                "data": [
                    {"duplicate": "last", "nested": {"array": [null, true, "中文"]}, "escaped\"column": "line\n\\\""},
                    {"duplicate": null, "nested": [1, {"key": "value"}], "escaped\"column": ""}
                ],
                "execution_time_ms": 7
            })
        );
    }
}
