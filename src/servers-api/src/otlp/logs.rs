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

use ahash::{HashMap, HashMapExt};
use api::helper::{ColumnDataTypeWrapper, timestamp_unit};
use api::v1::column_data_type_extension::TypeExt;
use api::v1::column_def::{options_from_column_schema, options_from_skipping};
use api::v1::value::ValueData;
use api::v1::{
    ColumnDataType, ColumnDataTypeExtension, ColumnOptions, ColumnSchema, JsonTypeExtension, Row,
    RowInsertRequest, Rows, SemanticType, Value as GreptimeValue,
};
use bytes::Bytes;
use common_catalog::consts::SERVICE_NAME_COLUMN;
use common_telemetry::warn;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datatypes::schema::SkippingIndexOptions;
use jsonb::{Number as JsonbNumber, Value as JsonbValue};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use pipeline::{
    ContextReq, GreptimePipelineParams, PipelineContext, PipelineWay, SchemaInfo, SelectInfo,
};
use session::context::QueryContextRef;
use snafu::{OptionExt, ensure};
use table::requests::TABLE_DATA_MODEL_LOG_V1;
use vrl::prelude::NotNan;
use vrl::value::{KeyString, Value as VrlValue};

use crate::error::{
    Error, IncompatibleSchemaSnafu, InvalidParameterSnafu, NotSupportedSnafu, Result,
    TimestampOverflowSnafu, UnsupportedJsonDataTypeForTagSnafu,
};
use crate::http::event::PipelineIngestRequest;
use crate::otlp::coerce::{coerce_value_data, is_supported_signed_to_unsigned_coercion};
use crate::otlp::trace::attributes::OtlpAnyValue;
use crate::otlp::utils::{bytes_to_hex_string, key_value_to_jsonb, resource_service_name};
use crate::pipeline::run_pipeline;
use crate::query_handler::PipelineHandlerRef;

pub const LOG_TABLE_NAME: &str = "opentelemetry_logs";
const EVENT_NAME_COLUMN: &str = "event_name";
const OBSERVED_TIMESTAMP_COLUMN: &str = "observed_timestamp";

/// Convert OpenTelemetry logs to GreptimeDB insert requests
///
/// See
/// <https://github.com/open-telemetry/opentelemetry-proto/blob/main/opentelemetry/proto/logs/v1/logs.proto>
/// for data structure of OTLP logs.
///
/// Returns `InsertRequests` and total number of rows to ingest
pub async fn to_grpc_insert_requests(
    request: ExportLogsServiceRequest,
    pipeline: PipelineWay,
    pipeline_params: GreptimePipelineParams,
    table_name: String,
    query_ctx: &QueryContextRef,
    pipeline_handler: PipelineHandlerRef,
) -> Result<ContextReq> {
    match pipeline {
        PipelineWay::OtlpLogDirect(select_info) => {
            let table = pipeline_handler
                .get_table(&table_name, query_ctx)
                .await
                .map_err(Error::from)?;
            // New tables get the v1 schema. Existing tables without the v1 marker keep
            // the legacy schema, so upgrading never alters their columns or keys.
            let v1_schema = table.as_deref().is_none_or(|table| {
                table.table_info().meta.options.data_model() == Some(TABLE_DATA_MODEL_LOG_V1)
            });
            let existing_schema = table
                .as_deref()
                .map(ExistingLogSchema::try_from_table)
                .transpose()?;
            let rows = parse_export_logs_service_request_to_rows(
                request,
                select_info,
                v1_schema,
                existing_schema.as_ref(),
                &table_name,
            )?;
            let insert_request = RowInsertRequest {
                rows: Some(rows),
                table_name,
            };

            Ok(ContextReq::default_opt_with_reqs(vec![insert_request]))
        }
        PipelineWay::Pipeline(pipeline_def) => {
            let array = parse_export_logs_service_request(request)?;

            let pipeline_ctx =
                PipelineContext::new(&pipeline_def, &pipeline_params, query_ctx.channel());
            run_pipeline(
                &pipeline_handler,
                &pipeline_ctx,
                PipelineIngestRequest {
                    table: table_name,
                    values: array,
                },
                query_ctx,
                true,
            )
            .await
        }
        _ => NotSupportedSnafu {
            feat: "Unsupported pipeline for logs",
        }
        .fail(),
    }
}

fn scope_to_pipeline_value(scope: Option<InstrumentationScope>) -> (VrlValue, VrlValue, VrlValue) {
    scope
        .map(|x| {
            (
                VrlValue::Object(key_value_to_map(x.attributes)),
                VrlValue::Bytes(x.version.into()),
                VrlValue::Bytes(x.name.into()),
            )
        })
        .unwrap_or((VrlValue::Null, VrlValue::Null, VrlValue::Null))
}

fn scope_to_jsonb(
    scope: Option<InstrumentationScope>,
) -> (JsonbValue<'static>, Option<String>, Option<String>) {
    scope
        .map(|x| {
            (
                key_value_to_jsonb(x.attributes),
                Some(x.version),
                Some(x.name),
            )
        })
        .unwrap_or((JsonbValue::Null, None, None))
}

fn checked_nanos(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value)
        .ok()
        .context(TimestampOverflowSnafu { error: field })
}

fn log_to_pipeline_value(
    log: LogRecord,
    resource_schema_url: VrlValue,
    resource_attr: VrlValue,
    scope_schema_url: VrlValue,
    scope_name: VrlValue,
    scope_version: VrlValue,
    scope_attrs: VrlValue,
) -> Result<VrlValue> {
    let log_attrs = VrlValue::Object(key_value_to_map(log.attributes));
    let mut map = BTreeMap::new();
    map.insert(
        "Timestamp".into(),
        VrlValue::Integer(checked_nanos(log.time_unix_nano, "log.time_unix_nano")?),
    );
    map.insert(
        "ObservedTimestamp".into(),
        VrlValue::Integer(checked_nanos(
            log.observed_time_unix_nano,
            "log.observed_time_unix_nano",
        )?),
    );

    // need to be convert to string
    map.insert(
        "TraceId".into(),
        VrlValue::Bytes(bytes_to_hex_string(&log.trace_id).into()),
    );
    map.insert(
        "SpanId".into(),
        VrlValue::Bytes(bytes_to_hex_string(&log.span_id).into()),
    );
    map.insert("TraceFlags".into(), VrlValue::Integer(log.flags as i64));
    map.insert(
        "SeverityText".into(),
        VrlValue::Bytes(log.severity_text.into()),
    );
    map.insert(
        "SeverityNumber".into(),
        VrlValue::Integer(log.severity_number as i64),
    );
    // need to be convert to string
    map.insert(
        "Body".into(),
        log.body
            .as_ref()
            .map(|x| VrlValue::Bytes(log_body_to_string(x).into()))
            .unwrap_or(VrlValue::Null),
    );
    map.insert("ResourceSchemaUrl".into(), resource_schema_url);

    map.insert("ResourceAttributes".into(), resource_attr);
    map.insert("ScopeSchemaUrl".into(), scope_schema_url);
    map.insert("ScopeName".into(), scope_name);
    map.insert("ScopeVersion".into(), scope_version);
    map.insert("ScopeAttributes".into(), scope_attrs);
    map.insert("LogAttributes".into(), log_attrs);
    Ok(VrlValue::Object(map))
}

/// Built-in columns of a direct OTLP log row, in row order.
///
/// The v1 schema puts `service_name` before `scope_name` because auto-create
/// orders the primary key by column order.
fn build_otlp_logs_identity_schema(v1_schema: bool) -> Result<Vec<ColumnSchema>> {
    let trace_id_options = if v1_schema {
        options_from_skipping(&SkippingIndexOptions::default())?
    } else {
        None
    };
    let mut columns = vec![
        (
            "timestamp",
            ColumnDataType::TimestampNanosecond,
            SemanticType::Timestamp,
            None,
            None,
        ),
        (
            "trace_id",
            ColumnDataType::String,
            SemanticType::Field,
            None,
            trace_id_options,
        ),
        (
            "span_id",
            ColumnDataType::String,
            SemanticType::Field,
            None,
            None,
        ),
        (
            "severity_text",
            ColumnDataType::String,
            SemanticType::Field,
            None,
            None,
        ),
        (
            "severity_number",
            ColumnDataType::Int32,
            SemanticType::Field,
            None,
            None,
        ),
        (
            "body",
            ColumnDataType::String,
            SemanticType::Field,
            None,
            Some(ColumnOptions {
                options: std::collections::HashMap::from([(
                    "fulltext".to_string(),
                    r#"{"enable":true}"#.to_string(),
                )]),
            }),
        ),
        (
            "log_attributes",
            ColumnDataType::Binary,
            SemanticType::Field,
            Some(ColumnDataTypeExtension {
                type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary.into())),
            }),
            None,
        ),
        (
            "trace_flags",
            ColumnDataType::Int32,
            SemanticType::Field,
            None,
            None,
        ),
    ];
    if v1_schema {
        columns.push((
            SERVICE_NAME_COLUMN,
            ColumnDataType::String,
            SemanticType::Tag,
            None,
            None,
        ));
    }
    columns.extend([
        (
            "scope_name",
            ColumnDataType::String,
            SemanticType::Tag,
            None,
            None,
        ),
        (
            "scope_version",
            ColumnDataType::String,
            SemanticType::Field,
            None,
            None,
        ),
        (
            "scope_attributes",
            ColumnDataType::Binary,
            SemanticType::Field,
            Some(ColumnDataTypeExtension {
                type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary.into())),
            }),
            None,
        ),
        (
            "scope_schema_url",
            ColumnDataType::String,
            SemanticType::Field,
            None,
            None,
        ),
        (
            "resource_attributes",
            ColumnDataType::Binary,
            SemanticType::Field,
            Some(ColumnDataTypeExtension {
                type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary.into())),
            }),
            None,
        ),
        (
            "resource_schema_url",
            ColumnDataType::String,
            SemanticType::Field,
            None,
            None,
        ),
    ]);
    if v1_schema {
        columns.extend([
            (
                EVENT_NAME_COLUMN,
                ColumnDataType::String,
                SemanticType::Field,
                None,
                None,
            ),
            (
                OBSERVED_TIMESTAMP_COLUMN,
                ColumnDataType::TimestampNanosecond,
                SemanticType::Field,
                None,
                None,
            ),
        ]);
    }

    Ok(columns
        .into_iter()
        .map(
            |(field_name, column_type, semantic_type, datatype_extension, options)| ColumnSchema {
                column_name: field_name.to_string(),
                datatype: column_type as i32,
                semantic_type: semantic_type as i32,
                datatype_extension,
                options,
            },
        )
        .collect())
}

#[derive(Clone)]
struct ExistingLogColumn {
    schema: ColumnSchema,
    datatype: ColumnDataType,
}

impl ExistingLogColumn {
    fn schema_for_request_type(&self, request_type: ColumnDataType) -> ColumnSchema {
        let mut schema = self.schema.clone();
        if request_type == ColumnDataType::Binary && self.is_json_binary() {
            schema.datatype = ColumnDataType::Binary as i32;
        }
        schema
    }

    fn is_json_binary(&self) -> bool {
        self.datatype == ColumnDataType::Json
            && matches!(
                self.schema
                    .datatype_extension
                    .as_ref()
                    .and_then(|datatype_extension| datatype_extension.type_ext.as_ref()),
                Some(TypeExt::JsonType(json_type))
                     if *json_type == JsonTypeExtension::JsonBinary as i32
            )
    }
}

#[derive(Default)]
struct ExistingLogSchema {
    columns: HashMap<String, ExistingLogColumn>,
}

impl ExistingLogSchema {
    fn try_from_table(table: &table::Table) -> Result<Self> {
        let table_info = table.table_info();
        Self::try_from_schema_parts(
            table.schema_ref().column_schemas(),
            &table_info.meta.primary_key_indices,
        )
    }

    fn try_from_schema_parts(
        column_schemas: &[datatypes::schema::ColumnSchema],
        primary_key_indices: &[usize],
    ) -> Result<Self> {
        let mut columns = HashMap::with_capacity(column_schemas.len());

        for (index, column_schema) in column_schemas.iter().enumerate() {
            let (datatype, datatype_extension) =
                ColumnDataTypeWrapper::try_from(column_schema.data_type.clone())
                    .map(|wrapper| wrapper.into_parts())
                    .map_err(Error::from)?;
            let semantic_type = if column_schema.is_time_index() {
                SemanticType::Timestamp
            } else if primary_key_indices.contains(&index) {
                SemanticType::Tag
            } else {
                SemanticType::Field
            };
            let schema = ColumnSchema {
                column_name: column_schema.name.clone(),
                datatype: datatype as i32,
                semantic_type: semantic_type as i32,
                datatype_extension,
                options: options_from_column_schema(column_schema),
            };
            columns.insert(
                schema.column_name.clone(),
                ExistingLogColumn { schema, datatype },
            );
        }

        Ok(Self { columns })
    }

    fn get(&self, column_name: &str) -> Option<&ExistingLogColumn> {
        self.columns.get(column_name)
    }
}

fn build_otlp_build_in_row(
    log: LogRecord,
    log_attr: &JsonbValue,
    service_name: Option<String>,
    parse_ctx: &ParseContext,
) -> Result<Row> {
    let ts = if log.time_unix_nano != 0 {
        checked_nanos(log.time_unix_nano, "log.time_unix_nano")?
    } else if log.observed_time_unix_nano != 0 {
        checked_nanos(log.observed_time_unix_nano, "log.observed_time_unix_nano")?
    } else {
        parse_ctx.receive_time_nanos
    };

    let mut row = vec![
        GreptimeValue {
            value_data: Some(ValueData::TimestampNanosecondValue(ts)),
        },
        GreptimeValue {
            value_data: Some(ValueData::StringValue(bytes_to_hex_string(&log.trace_id))),
        },
        GreptimeValue {
            value_data: Some(ValueData::StringValue(bytes_to_hex_string(&log.span_id))),
        },
        GreptimeValue {
            value_data: Some(ValueData::StringValue(log.severity_text)),
        },
        GreptimeValue {
            value_data: Some(ValueData::I32Value(log.severity_number)),
        },
        GreptimeValue {
            value_data: log
                .body
                .as_ref()
                .map(|x| ValueData::StringValue(log_body_to_string(x))),
        },
        GreptimeValue {
            value_data: Some(ValueData::BinaryValue(log_attr.to_vec())),
        },
        GreptimeValue {
            value_data: Some(ValueData::I32Value(log.flags as i32)),
        },
    ];
    if parse_ctx.v1_schema {
        row.push(GreptimeValue {
            value_data: service_name.map(ValueData::StringValue),
        });
    }
    row.extend([
        GreptimeValue {
            value_data: parse_ctx.scope_name.clone().map(ValueData::StringValue),
        },
        GreptimeValue {
            value_data: parse_ctx.scope_version.clone().map(ValueData::StringValue),
        },
        GreptimeValue {
            value_data: Some(ValueData::BinaryValue(parse_ctx.scope_attrs.to_vec())),
        },
        GreptimeValue {
            value_data: Some(ValueData::StringValue(parse_ctx.scope_url.clone())),
        },
        GreptimeValue {
            value_data: Some(ValueData::BinaryValue(parse_ctx.resource_attr.to_vec())),
        },
        GreptimeValue {
            value_data: Some(ValueData::StringValue(parse_ctx.resource_url.clone())),
        },
    ]);
    if parse_ctx.v1_schema {
        row.extend([
            GreptimeValue {
                value_data: (!log.event_name.is_empty())
                    .then_some(ValueData::StringValue(log.event_name)),
            },
            GreptimeValue {
                value_data: (log.observed_time_unix_nano != 0)
                    .then(|| {
                        checked_nanos(log.observed_time_unix_nano, "log.observed_time_unix_nano")
                    })
                    .transpose()?
                    .map(ValueData::TimestampNanosecondValue),
            },
        ]);
    }
    Ok(Row { values: row })
}

/// Reads a `service_name` value the request asked to extract from `attrs`, with
/// the same key matching and type rules as other extract keys.
fn extracted_service_name(attrs: &JsonbValue) -> Result<Option<String>> {
    attrs
        .get_by_name_ignore_case(SERVICE_NAME_COLUMN)
        .cloned()
        .map(|value| scalar_attr_to_string(SERVICE_NAME_COLUMN, value))
        .transpose()
        .map(Option::flatten)
}

fn scalar_attr_to_string(name: &str, value: JsonbValue) -> Result<Option<String>> {
    Ok(jsonb_value_to_log_value_data(name, value, true)?
        .and_then(|(value_data, _)| stringify_scalar_value(value_data))
        .and_then(|value_data| match value_data {
            ValueData::StringValue(value) => Some(value),
            _ => None,
        }))
}

fn extract_field_from_attr_and_combine_schema(
    select_info: &SelectInfo,
    select_schema: &mut SchemaInfo,
    attrs: &jsonb::Value,
    existing_schema: Option<&ExistingLogSchema>,
    table_name: &str,
) -> Result<Vec<GreptimeValue>> {
    // note we use schema.len instead of select_keys.len
    // because the len of the row value should always matches the len of the schema
    let mut extracted_values = vec![GreptimeValue::default(); select_schema.schema.len()];

    for key in select_info.keys.iter() {
        let Some(value) = attrs.get_by_name_ignore_case(key).cloned() else {
            continue;
        };
        let Some((schema, value)) =
            decide_column_schema_and_convert_value(key, value, existing_schema, table_name)?
        else {
            continue;
        };

        if let Some(index) = select_schema.index.get(key) {
            let column_schema = &select_schema.schema[*index];
            let column_schema: ColumnSchema = column_schema.clone().try_into()?;
            // datatype of the same column name should be the same
            ensure!(
                column_schema.datatype == schema.datatype,
                IncompatibleSchemaSnafu {
                    column_name: key,
                    datatype: column_schema.datatype().as_str_name(),
                    expected: column_schema.datatype,
                    actual: schema.datatype,
                }
            );
            extracted_values[*index] = value;
        } else {
            select_schema.schema.push(schema.try_into()?);
            select_schema
                .index
                .insert(key.clone(), select_schema.schema.len() - 1);
            extracted_values.push(value);
        }
    }

    Ok(extracted_values)
}

fn decide_column_schema_and_convert_value(
    column_name: &str,
    value: JsonbValue,
    existing_schema: Option<&ExistingLogSchema>,
    table_name: &str,
) -> Result<Option<(ColumnSchema, GreptimeValue)>> {
    if let Some(existing_column) = existing_schema.and_then(|schema| schema.get(column_name)) {
        return decide_existing_column_schema_and_convert_value(
            column_name,
            value,
            existing_column,
            table_name,
        );
    }

    let Some((value_data, column_type)) = jsonb_value_to_log_value_data(column_name, value, false)?
    else {
        return Ok(None);
    };
    Ok(Some((
        ColumnSchema {
            column_name: column_name.to_string(),
            datatype: column_type as i32,
            semantic_type: SemanticType::Tag as i32,
            datatype_extension: None,
            options: None,
        },
        GreptimeValue {
            value_data: Some(value_data),
        },
    )))
}

fn decide_existing_column_schema_and_convert_value(
    column_name: &str,
    value: JsonbValue,
    existing_column: &ExistingLogColumn,
    table_name: &str,
) -> Result<Option<(ColumnSchema, GreptimeValue)>> {
    let Some((value_data, request_type)) = jsonb_value_to_log_value_data(column_name, value, true)?
    else {
        return Ok(None);
    };
    let value_data = coerce_log_value_data(
        Some(value_data),
        existing_column.datatype,
        request_type,
        existing_column.is_json_binary(),
        column_name,
        table_name,
    )?;

    Ok(Some((
        existing_column.schema.clone(),
        GreptimeValue { value_data },
    )))
}

/// Converts a JSON `UInt64` number into the signed value used by built-in
/// log columns. `JsonbNumber::UInt64` only arises for values that do not fit
/// in `i64` (see `decide_column_schema_and_convert_value`), so the conversion
/// is fallible: wrapping to a negative number would silently corrupt the
/// value (a counter reading back as negative), so out-of-range values are
/// rejected instead.
fn jsonb_uint64_to_log_value(u: u64, column_name: &str) -> Result<i64> {
    i64::try_from(u).map_err(|_| InvalidParameterSnafu {
        reason: format!(
            "uint64 value {u} in column '{column_name}' exceeds the i64 range supported by built-in log columns"
        ),
    }
    .build())
}

fn jsonb_value_to_log_value_data(
    column_name: &str,
    value: JsonbValue,
    allow_float: bool,
) -> Result<Option<(ValueData, ColumnDataType)>> {
    match value {
        JsonbValue::String(s) => Ok(Some((
            ValueData::StringValue(s.into()),
            ColumnDataType::String,
        ))),
        JsonbValue::Number(n) => match n {
            JsonbNumber::Int64(i) => Ok(Some((ValueData::I64Value(i), ColumnDataType::Int64))),
            JsonbNumber::Float64(f) if allow_float => {
                Ok(Some((ValueData::F64Value(f), ColumnDataType::Float64)))
            }
            JsonbNumber::Float64(_) => UnsupportedJsonDataTypeForTagSnafu {
                ty: "FLOAT".to_string(),
                key: column_name,
            }
            .fail(),
            JsonbNumber::Decimal64(_) | JsonbNumber::Decimal128(_) | JsonbNumber::Decimal256(_) => {
                UnsupportedJsonDataTypeForTagSnafu {
                    ty: "DECIMAL".to_string(),
                    key: column_name,
                }
                .fail()
            }
            JsonbNumber::UInt64(u) => Ok(Some((
                ValueData::I64Value(jsonb_uint64_to_log_value(u, column_name)?),
                ColumnDataType::Int64,
            ))),
        },
        JsonbValue::Bool(b) => Ok(Some((ValueData::BoolValue(b), ColumnDataType::Boolean))),
        JsonbValue::Array(_) | JsonbValue::Object(_) => UnsupportedJsonDataTypeForTagSnafu {
            ty: "Json".to_string(),
            key: column_name,
        }
        .fail(),
        JsonbValue::Binary(_) => UnsupportedJsonDataTypeForTagSnafu {
            ty: "Binary".to_string(),
            key: column_name,
        }
        .fail(),
        JsonbValue::Date(_) => UnsupportedJsonDataTypeForTagSnafu {
            ty: "Date".to_string(),
            key: column_name,
        }
        .fail(),
        JsonbValue::Timestamp(_) => UnsupportedJsonDataTypeForTagSnafu {
            ty: "Timestamp".to_string(),
            key: column_name,
        }
        .fail(),
        JsonbValue::TimestampTz(_) => UnsupportedJsonDataTypeForTagSnafu {
            ty: "TimestampTz".to_string(),
            key: column_name,
        }
        .fail(),
        JsonbValue::Interval(_) => UnsupportedJsonDataTypeForTagSnafu {
            ty: "Interval".to_string(),
            key: column_name,
        }
        .fail(),
        JsonbValue::Null => Ok(None),
    }
}

fn align_rows_with_existing_schema(
    schemas: &mut [ColumnSchema],
    rows: &mut [Row],
    existing_schema: Option<&ExistingLogSchema>,
    table_name: &str,
) -> Result<()> {
    let Some(existing_schema) = existing_schema else {
        return Ok(());
    };

    for (column_idx, schema) in schemas.iter_mut().enumerate() {
        let request_type = schema.datatype();
        let Some(existing_column) = existing_schema.get(&schema.column_name) else {
            // Existing tables own their primary key definition; request-only
            // columns must not expand it.
            if schema.semantic_type() == SemanticType::Tag {
                schema.semantic_type = SemanticType::Field as i32;
            }
            continue;
        };

        // The request schema already accounts for binary-encoded JSON. When
        // types agree only the column metadata needs to be replaced.
        let target_schema = existing_column.schema_for_request_type(request_type);
        if target_schema.datatype == schema.datatype {
            *schema = target_schema;
            continue;
        }
        let target_type = existing_column.datatype;
        let target_is_json_binary = existing_column.is_json_binary();
        for row in rows.iter_mut() {
            let Some(value) = row.values.get_mut(column_idx) else {
                continue;
            };
            value.value_data = coerce_log_value_data(
                value.value_data.take(),
                target_type,
                request_type,
                target_is_json_binary,
                &schema.column_name,
                table_name,
            )?;
        }
        *schema = target_schema;
    }

    Ok(())
}

fn coerce_log_value_data(
    value_data: Option<ValueData>,
    target_type: ColumnDataType,
    request_type: ColumnDataType,
    target_is_json_binary: bool,
    column_name: &str,
    table_name: &str,
) -> Result<Option<ValueData>> {
    let Some(value_data) = value_data else {
        return Ok(None);
    };

    if request_type == target_type {
        return Ok(Some(value_data));
    }

    if request_type == ColumnDataType::Binary && target_is_json_binary {
        return Ok(Some(value_data));
    }

    if is_timestamp_type(request_type)
        && let Some(target_unit) = timestamp_unit(target_type)
    {
        return align_timestamp_value(value_data, target_unit, column_name, table_name).map(Some);
    }

    // Only the signed -> unsigned pairs shared with traces apply to non-String
    // targets; String -> numeric stays rejected on the log path.
    if target_type == ColumnDataType::String {
        if let Ok(value_data) =
            coerce_value_data(&Some(value_data.clone()), target_type, request_type)
        {
            return Ok(value_data);
        }
        if let Some(value_data) = stringify_scalar_value(value_data) {
            return Ok(Some(value_data));
        }
    } else if is_supported_signed_to_unsigned_coercion(request_type, target_type)
        && let Ok(Some(value_data)) =
            coerce_value_data(&Some(value_data), target_type, request_type)
    {
        return Ok(Some(value_data));
    }

    InvalidParameterSnafu {
        reason: format!(
            "failed to align log column '{}' in table '{}' from {:?} to {:?}",
            column_name, table_name, request_type, target_type
        ),
    }
    .fail()
}

fn stringify_scalar_value(value_data: ValueData) -> Option<ValueData> {
    let value = match value_data {
        ValueData::StringValue(value) => value,
        ValueData::BoolValue(value) => value.to_string(),
        ValueData::I8Value(value) => value.to_string(),
        ValueData::I16Value(value) => value.to_string(),
        ValueData::I32Value(value) => value.to_string(),
        ValueData::I64Value(value) => value.to_string(),
        ValueData::U8Value(value) => value.to_string(),
        ValueData::U16Value(value) => value.to_string(),
        ValueData::U32Value(value) => value.to_string(),
        ValueData::U64Value(value) => value.to_string(),
        ValueData::F32Value(value) => value.to_string(),
        ValueData::F64Value(value) => value.to_string(),
        _ => return None,
    };
    Some(ValueData::StringValue(value))
}

fn align_timestamp_value(
    value_data: ValueData,
    target_unit: TimeUnit,
    column_name: &str,
    table_name: &str,
) -> Result<ValueData> {
    let timestamp = match value_data {
        ValueData::TimestampSecondValue(value) => Timestamp::new_second(value),
        ValueData::TimestampMillisecondValue(value) => Timestamp::new_millisecond(value),
        ValueData::TimestampMicrosecondValue(value) => Timestamp::new_microsecond(value),
        ValueData::TimestampNanosecondValue(value) => Timestamp::new_nanosecond(value),
        value_data => {
            return InvalidParameterSnafu {
                reason: format!(
                    "failed to align log column '{}' in table '{}' from non-timestamp value {:?}",
                    column_name, table_name, value_data
                ),
            }
            .fail();
        }
    };
    let timestamp = timestamp.convert_to(target_unit).ok_or_else(|| {
        InvalidParameterSnafu {
            reason: format!(
                "failed to align log column '{}' in table '{}' to timestamp unit {}",
                column_name, table_name, target_unit
            ),
        }
        .build()
    })?;

    Ok(match target_unit {
        TimeUnit::Second => ValueData::TimestampSecondValue(timestamp.value()),
        TimeUnit::Millisecond => ValueData::TimestampMillisecondValue(timestamp.value()),
        TimeUnit::Microsecond => ValueData::TimestampMicrosecondValue(timestamp.value()),
        TimeUnit::Nanosecond => ValueData::TimestampNanosecondValue(timestamp.value()),
    })
}

fn is_timestamp_type(datatype: ColumnDataType) -> bool {
    timestamp_unit(datatype).is_some()
}

fn parse_export_logs_service_request_to_rows(
    request: ExportLogsServiceRequest,
    mut select_info: Box<SelectInfo>,
    v1_schema: bool,
    existing_schema: Option<&ExistingLogSchema>,
    table_name: &str,
) -> Result<Rows> {
    let mut schemas = build_otlp_logs_identity_schema(v1_schema)?;

    // Extract keys named after v1 built-in columns would add duplicate columns. A
    // `service_name` key fills the built-in column; `event_name` and
    // `observed_timestamp` keep the LogRecord values, and the attribute stays in
    // `log_attributes`.
    let extract_service_name = v1_schema
        && select_info
            .keys
            .iter()
            .any(|key| key == SERVICE_NAME_COLUMN);
    if v1_schema {
        select_info.keys.retain(|key| {
            !matches!(
                key.as_str(),
                SERVICE_NAME_COLUMN | EVENT_NAME_COLUMN | OBSERVED_TIMESTAMP_COLUMN
            )
        });
    }
    let mut parse_ctx = ParseContext::new(
        select_info,
        v1_schema,
        extract_service_name,
        existing_schema,
        table_name,
    );
    let mut rows = parse_resource(&mut parse_ctx, request.resource_logs)?;

    schemas.extend(parse_ctx.select_schema.column_schemas()?);
    align_rows_with_existing_schema(&mut schemas, &mut rows, existing_schema, table_name)?;

    rows.iter_mut().for_each(|row| {
        row.values.resize(schemas.len(), GreptimeValue::default());
    });

    Ok(Rows {
        schema: schemas,
        rows,
    })
}

fn parse_resource(
    parse_ctx: &mut ParseContext,
    resource_logs_vec: Vec<ResourceLogs>,
) -> Result<Vec<Row>> {
    let total_len = resource_logs_vec
        .iter()
        .flat_map(|r| r.scope_logs.iter())
        .map(|s| s.log_records.len())
        .sum();

    let mut results = Vec::with_capacity(total_len);

    for r in resource_logs_vec {
        let mut resource_service = None;
        let resource_attr = match r.resource {
            Some(resource) => {
                if parse_ctx.v1_schema {
                    resource_service = resource_service_name(&resource.attributes);
                }
                key_value_to_jsonb(resource.attributes)
            }
            None => JsonbValue::Null,
        };

        parse_ctx.resource_url = r.schema_url;
        if parse_ctx.v1_schema {
            let extracted = if parse_ctx.extract_service_name {
                extracted_service_name(&resource_attr)?
            } else {
                None
            };
            parse_ctx.resource_service_name = extracted.or(resource_service);
        }

        parse_ctx.resource_uplift_values = extract_field_from_attr_and_combine_schema(
            &parse_ctx.select_info,
            &mut parse_ctx.select_schema,
            &resource_attr,
            parse_ctx.existing_schema,
            parse_ctx.table_name,
        )?;

        let rows = parse_scope(r.scope_logs, resource_attr, parse_ctx)?;
        results.extend(rows);
    }
    Ok(results)
}

/// Each log row owns its JSONB bytes. Cache the encoding only for groups
/// with multiple rows, so a single row can use the encoder's buffer directly.
enum GroupAttributes {
    Raw(JsonbValue<'static>),
    Encoded(Vec<u8>),
}

impl GroupAttributes {
    fn new(attrs: JsonbValue<'static>, rows: usize) -> Self {
        if rows > 1 {
            Self::Encoded(attrs.to_vec())
        } else {
            Self::Raw(attrs)
        }
    }

    fn to_vec(&self) -> Vec<u8> {
        match self {
            Self::Raw(attrs) => attrs.to_vec(),
            Self::Encoded(bytes) => bytes.clone(),
        }
    }
}

struct ParseContext<'a> {
    receive_time_nanos: i64,
    // input selected keys
    select_info: Box<SelectInfo>,
    v1_schema: bool,
    extract_service_name: bool,
    existing_schema: Option<&'a ExistingLogSchema>,
    table_name: &'a str,
    // schema infos for selected keys from resource/scope/log for current request
    // since the value override from bottom to top, the max capacity is the length of the keys
    select_schema: SchemaInfo,

    // extracted and uplifted values using select keys
    resource_uplift_values: Vec<GreptimeValue>,
    scope_uplift_values: Vec<GreptimeValue>,

    // passdown values
    resource_url: String,
    resource_attr: GroupAttributes,
    scope_name: Option<String>,
    scope_version: Option<String>,
    scope_url: String,
    scope_attrs: GroupAttributes,
    // `service_name` values resolved at the resource and scope levels; a log
    // record falls back to them when its own attributes don't carry one
    resource_service_name: Option<String>,
    scope_service_name: Option<String>,
}

impl<'a> ParseContext<'a> {
    pub fn new(
        select_info: Box<SelectInfo>,
        v1_schema: bool,
        extract_service_name: bool,
        existing_schema: Option<&'a ExistingLogSchema>,
        table_name: &'a str,
    ) -> ParseContext<'a> {
        let len = select_info.keys.len();
        ParseContext {
            receive_time_nanos: Timestamp::current_time(TimeUnit::Nanosecond).value(),
            select_info,
            v1_schema,
            extract_service_name,
            existing_schema,
            table_name,
            select_schema: SchemaInfo::with_capacity(len),
            resource_uplift_values: vec![],
            scope_uplift_values: vec![],
            resource_url: String::new(),
            resource_attr: GroupAttributes::Raw(JsonbValue::Null),
            scope_name: None,
            scope_version: None,
            scope_url: String::new(),
            scope_attrs: GroupAttributes::Raw(JsonbValue::Null),
            resource_service_name: None,
            scope_service_name: None,
        }
    }
}

fn parse_scope(
    scopes_log_vec: Vec<ScopeLogs>,
    resource_attr: JsonbValue<'static>,
    parse_ctx: &mut ParseContext,
) -> Result<Vec<Row>> {
    let len = scopes_log_vec.iter().map(|l| l.log_records.len()).sum();
    let mut results = Vec::with_capacity(len);
    parse_ctx.resource_attr = GroupAttributes::new(resource_attr, len);

    for scope_logs in scopes_log_vec {
        let (scope_attrs, scope_version, scope_name) = scope_to_jsonb(scope_logs.scope);
        parse_ctx.scope_name = scope_name;
        parse_ctx.scope_version = scope_version;
        parse_ctx.scope_url = scope_logs.schema_url;
        parse_ctx.scope_service_name = if parse_ctx.extract_service_name {
            extracted_service_name(&scope_attrs)?
        } else {
            None
        };

        parse_ctx.scope_uplift_values = extract_field_from_attr_and_combine_schema(
            &parse_ctx.select_info,
            &mut parse_ctx.select_schema,
            &scope_attrs,
            parse_ctx.existing_schema,
            parse_ctx.table_name,
        )?;

        parse_ctx.scope_attrs = GroupAttributes::new(scope_attrs, scope_logs.log_records.len());
        let rows = parse_log(scope_logs.log_records, parse_ctx)?;
        results.extend(rows);
    }
    Ok(results)
}

fn parse_log(log_records: Vec<LogRecord>, parse_ctx: &mut ParseContext) -> Result<Vec<Row>> {
    let mut result = Vec::with_capacity(log_records.len());

    for mut log in log_records {
        let log_attr = key_value_to_jsonb(std::mem::take(&mut log.attributes));
        let service_name = if parse_ctx.v1_schema {
            let extracted = if parse_ctx.extract_service_name {
                extracted_service_name(&log_attr)?
            } else {
                None
            };
            extracted
                .or_else(|| parse_ctx.scope_service_name.clone())
                .or_else(|| parse_ctx.resource_service_name.clone())
        } else {
            None
        };
        let mut row = build_otlp_build_in_row(log, &log_attr, service_name, parse_ctx)?;

        let log_values = extract_field_from_attr_and_combine_schema(
            &parse_ctx.select_info,
            &mut parse_ctx.select_schema,
            &log_attr,
            parse_ctx.existing_schema,
            parse_ctx.table_name,
        )?;

        let extracted_values = merge_values(
            log_values,
            &parse_ctx.scope_uplift_values,
            &parse_ctx.resource_uplift_values,
        );

        row.values.extend(extracted_values);

        result.push(row);
    }
    Ok(result)
}

fn merge_values(
    log: Vec<GreptimeValue>,
    scope: &[GreptimeValue],
    resource: &[GreptimeValue],
) -> Vec<GreptimeValue> {
    log.into_iter()
        .enumerate()
        .map(|(i, value)| GreptimeValue {
            value_data: value
                .value_data
                .or_else(|| scope.get(i).and_then(|x| x.value_data.clone()))
                .or_else(|| resource.get(i).and_then(|x| x.value_data.clone())),
        })
        .collect()
}

/// transform otlp logs request to pipeline value
/// https://opentelemetry.io/docs/concepts/signals/logs/
fn parse_export_logs_service_request(request: ExportLogsServiceRequest) -> Result<Vec<VrlValue>> {
    let mut result = Vec::new();
    for r in request.resource_logs {
        let resource_attr = r
            .resource
            .map(|x| VrlValue::Object(key_value_to_map(x.attributes)))
            .unwrap_or(VrlValue::Null);
        let resource_schema_url = VrlValue::Bytes(r.schema_url.into());
        for scope_logs in r.scope_logs {
            let (scope_attrs, scope_version, scope_name) =
                scope_to_pipeline_value(scope_logs.scope);
            let scope_schema_url = VrlValue::Bytes(scope_logs.schema_url.into());
            for log in scope_logs.log_records {
                let value = log_to_pipeline_value(
                    log,
                    resource_schema_url.clone(),
                    resource_attr.clone(),
                    scope_schema_url.clone(),
                    scope_name.clone(),
                    scope_version.clone(),
                    scope_attrs.clone(),
                )?;
                result.push(value);
            }
        }
    }
    Ok(result)
}

// convert AnyValue to pipeline value
fn any_value_to_vrl_value(value: any_value::Value) -> VrlValue {
    match value {
        any_value::Value::StringValue(s) => VrlValue::Bytes(s.into()),
        any_value::Value::IntValue(i) => VrlValue::Integer(i),
        // VRL has no NaN float; like other unrepresentable values, NaN becomes null.
        any_value::Value::DoubleValue(d) => NotNan::new(d).map_or(VrlValue::Null, VrlValue::Float),
        any_value::Value::BoolValue(b) => VrlValue::Boolean(b),
        any_value::Value::ArrayValue(array_value) => {
            let values = array_value
                .values
                .into_iter()
                .filter_map(|v| v.value.map(any_value_to_vrl_value))
                .collect();
            VrlValue::Array(values)
        }
        any_value::Value::KvlistValue(key_value_list) => {
            VrlValue::Object(key_value_to_map(key_value_list.values))
        }
        any_value::Value::BytesValue(items) => VrlValue::Bytes(Bytes::from(items)),
        // `StringValueStrindex` references the Profiling signal's
        // `ProfilesDictionary.string_table`, which is unavailable to logs/traces.
        // Per the OTLP spec, non-Profiling receivers must treat it as a non-fatal
        // issue and process the value as if it were absent.
        any_value::Value::StringValueStrindex(_) => {
            warn!(
                "encountered a profiling-only `StringValueStrindex` value in a non-profiling signal; ignoring"
            );
            VrlValue::Null
        }
    }
}

// convert otlp keyValue vec to map
fn key_value_to_map(key_values: Vec<KeyValue>) -> BTreeMap<KeyString, VrlValue> {
    let mut map = BTreeMap::new();
    for kv in key_values {
        let value = match kv.value {
            Some(value) => match value.value {
                Some(value) => any_value_to_vrl_value(value),
                None => VrlValue::Null,
            },
            None => VrlValue::Null,
        };
        map.insert(kv.key.into(), value);
    }
    map
}

fn log_body_to_string(body: &AnyValue) -> String {
    let otlp_value = OtlpAnyValue::from(body);
    otlp_value.to_string()
}

#[cfg(test)]
mod tests {
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema as DatatypesColumnSchema;
    use opentelemetry_proto::tonic::common::v1::any_value::Value as OtlpValue;

    use super::*;
    use crate::otlp::trace::KEY_SERVICE_NAME;

    fn time_column(datatype: ConcreteDataType) -> DatatypesColumnSchema {
        DatatypesColumnSchema::new("timestamp", datatype, false).with_time_index(true)
    }

    fn column(name: &str, datatype: ConcreteDataType) -> DatatypesColumnSchema {
        DatatypesColumnSchema::new(name, datatype, true)
    }

    fn existing_schema(
        columns: Vec<DatatypesColumnSchema>,
        primary_key_indices: &[usize],
    ) -> ExistingLogSchema {
        ExistingLogSchema::try_from_schema_parts(&columns, primary_key_indices).unwrap()
    }

    fn existing_uint32_trace_flags_schema() -> ExistingLogSchema {
        existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("trace_flags", ConcreteDataType::uint32_datatype()),
            ],
            &[],
        )
    }

    fn kv(key: &str, value: OtlpValue) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue { value: Some(value) }),
            ..Default::default()
        }
    }

    fn request_with_log_attrs(attrs: Vec<KeyValue>) -> ExportLogsServiceRequest {
        request_with_log_attrs_and_flags(attrs, 0)
    }

    fn request_with_log_attrs_and_flags(
        attrs: Vec<KeyValue>,
        flags: u32,
    ) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_234_000_000,
                        trace_id: vec![1; 16],
                        flags,
                        attributes: attrs,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    fn parse_with_select(
        request: ExportLogsServiceRequest,
        select: &str,
        existing_schema: Option<&ExistingLogSchema>,
    ) -> Result<Rows> {
        // Mirrors production: only new tables get the v1 schema, and the existing
        // schemas built here carry no v1 marker.
        parse_export_logs_service_request_to_rows(
            request,
            Box::new(SelectInfo::from(select.to_string())),
            existing_schema.is_none(),
            existing_schema,
            "test_logs",
        )
    }

    fn column_index(rows: &Rows, name: &str) -> usize {
        rows.schema
            .iter()
            .position(|schema| schema.column_name == name)
            .unwrap()
    }

    fn request_with_timestamps(time: u64, observed: u64) -> ExportLogsServiceRequest {
        let mut request = request_with_log_attrs(vec![]);
        let log = &mut request.resource_logs[0].scope_logs[0].log_records[0];
        log.time_unix_nano = time;
        log.observed_time_unix_nano = observed;
        request
    }

    fn parse_timestamps(time: u64, observed: u64) -> Result<Rows> {
        parse_with_select(request_with_timestamps(time, observed), "", None)
    }

    #[test]
    fn test_log_timestamp_fallback() {
        let now = || Timestamp::current_time(TimeUnit::Nanosecond).value();
        let before = now();
        let rows = parse_timestamps(0, 0).unwrap();
        let Some(ValueData::TimestampNanosecondValue(ts)) = value_at(&rows, 0, "timestamp") else {
            panic!("missing receive timestamp");
        };
        assert!((before..=now()).contains(&ts));
        assert_eq!(None, value_at(&rows, 0, "observed_timestamp"));

        let rows = parse_timestamps(0, 123).unwrap();
        for column in ["timestamp", "observed_timestamp"] {
            assert_eq!(
                Some(ValueData::TimestampNanosecondValue(123)),
                value_at(&rows, 0, column)
            );
        }
    }

    #[test]
    fn test_log_timestamp_overflow() {
        let overflow = i64::MAX as u64 + 1;
        for (time, observed) in [(overflow, 0), (0, overflow), (1, overflow)] {
            assert!(matches!(
                parse_timestamps(time, observed),
                Err(Error::TimestampOverflow { .. })
            ));
        }
    }

    #[test]
    fn test_pipeline_log_timestamps_checked_and_raw() {
        for (time, observed) in [
            (0, 0),
            (0, 123),
            (100, 200),
            (i64::MAX as u64, i64::MAX as u64),
        ] {
            let values =
                parse_export_logs_service_request(request_with_timestamps(time, observed)).unwrap();
            let VrlValue::Object(map) = &values[0] else {
                panic!("expected pipeline log object");
            };
            assert_eq!(Some(&VrlValue::Integer(time as i64)), map.get("Timestamp"));
            assert_eq!(
                Some(&VrlValue::Integer(observed as i64)),
                map.get("ObservedTimestamp")
            );
        }

        let overflow = i64::MAX as u64 + 1;
        for (time, observed) in [(overflow, 0), (0, overflow), (1, overflow)] {
            assert!(matches!(
                parse_export_logs_service_request(request_with_timestamps(time, observed)),
                Err(Error::TimestampOverflow { .. })
            ));
        }
    }

    #[test]
    fn test_no_existing_table_preserves_direct_schema() {
        let rows = parse_with_select(request_with_log_attrs(vec![]), "", None).unwrap();

        assert_eq!(rows.schema[0].column_name, "timestamp");
        assert_eq!(
            rows.schema[0].datatype,
            ColumnDataType::TimestampNanosecond as i32
        );
        assert_eq!(rows.schema[0].semantic_type, SemanticType::Timestamp as i32);
        let scope_name_idx = column_index(&rows, "scope_name");
        assert_eq!(
            rows.schema[scope_name_idx].semantic_type,
            SemanticType::Tag as i32
        );
    }

    fn request_with_resource_and_logs(
        resource_attrs: Vec<KeyValue>,
        log_records: Vec<LogRecord>,
    ) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(opentelemetry_proto::tonic::resource::v1::Resource {
                    attributes: resource_attrs,
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: "com.example.Checkout".to_string(),
                        ..Default::default()
                    }),
                    log_records,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    fn value_at(rows: &Rows, row: usize, column: &str) -> Option<ValueData> {
        rows.rows[row].values[column_index(rows, column)]
            .value_data
            .clone()
    }

    #[test]
    fn test_log_attributes_follow_resource_and_scope_boundaries() {
        let resource = vec![kv("host", OtlpValue::IntValue(1))];
        let scope = vec![kv("debug", OtlpValue::BoolValue(true))];
        let mut request = request_with_resource_and_logs(
            resource.clone(),
            vec![LogRecord::default(), LogRecord::default()],
        );
        let scopes = &mut request.resource_logs[0].scope_logs;
        scopes[0].scope.as_mut().unwrap().attributes = scope.clone();
        scopes.push(ScopeLogs::default());
        scopes.push(ScopeLogs {
            log_records: vec![LogRecord::default()],
            ..Default::default()
        });
        request.resource_logs.push(ResourceLogs {
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope::default()),
                log_records: vec![LogRecord::default()],
                ..Default::default()
            }],
            ..Default::default()
        });

        let rows = parse_with_select(request, "host,debug", None).unwrap();
        assert_eq!(rows.rows.len(), 4);
        let resource = key_value_to_jsonb(resource);
        let scope = key_value_to_jsonb(scope);
        let empty = key_value_to_jsonb(vec![]);
        let null = JsonbValue::Null;
        for (i, (resource, scope)) in [
            (&resource, &scope),
            (&resource, &scope),
            (&resource, &null),
            (&null, &empty),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                value_at(&rows, i, "resource_attributes"),
                Some(ValueData::BinaryValue(resource.to_vec()))
            );
            assert_eq!(
                value_at(&rows, i, "scope_attributes"),
                Some(ValueData::BinaryValue(scope.to_vec()))
            );
            assert_eq!(
                value_at(&rows, i, "host"),
                (i < 3).then_some(ValueData::I64Value(1))
            );
            assert_eq!(
                value_at(&rows, i, "debug"),
                (i < 2).then_some(ValueData::BoolValue(true))
            );
        }
    }

    #[test]
    fn test_new_table_uses_v1_schema() {
        let request = request_with_resource_and_logs(
            vec![kv(
                KEY_SERVICE_NAME,
                OtlpValue::StringValue("checkout".to_string()),
            )],
            vec![
                LogRecord {
                    time_unix_nano: 1_000,
                    observed_time_unix_nano: 2_000,
                    event_name: "gen_ai.choice".to_string(),
                    ..Default::default()
                },
                LogRecord {
                    time_unix_nano: 3_000,
                    ..Default::default()
                },
            ],
        );
        let rows = parse_with_select(request, "", None).unwrap();

        // Auto-create orders the primary key by column order.
        let tags: Vec<_> = rows
            .schema
            .iter()
            .filter(|schema| schema.semantic_type == SemanticType::Tag as i32)
            .map(|schema| schema.column_name.as_str())
            .collect();
        assert_eq!(tags, [SERVICE_NAME_COLUMN, "scope_name"]);
        let trace_id = &rows.schema[column_index(&rows, "trace_id")];
        assert!(
            trace_id
                .options
                .as_ref()
                .is_some_and(|options| options.options.contains_key("skipping_index"))
        );

        assert_eq!(
            value_at(&rows, 0, SERVICE_NAME_COLUMN),
            Some(ValueData::StringValue("checkout".to_string()))
        );
        assert_eq!(
            value_at(&rows, 0, EVENT_NAME_COLUMN),
            Some(ValueData::StringValue("gen_ai.choice".to_string()))
        );
        assert_eq!(
            value_at(&rows, 0, OBSERVED_TIMESTAMP_COLUMN),
            Some(ValueData::TimestampNanosecondValue(2_000))
        );
        // Empty event name and zero observed time mean "absent" in OTLP.
        assert_eq!(value_at(&rows, 1, EVENT_NAME_COLUMN), None);
        assert_eq!(value_at(&rows, 1, OBSERVED_TIMESTAMP_COLUMN), None);
    }

    #[test]
    fn test_extracted_service_name_overrides_resource_service_name() {
        let mut request = request_with_resource_and_logs(
            vec![kv(
                KEY_SERVICE_NAME,
                OtlpValue::StringValue("from-resource".to_string()),
            )],
            vec![
                LogRecord {
                    attributes: vec![
                        kv(
                            SERVICE_NAME_COLUMN,
                            OtlpValue::StringValue("from-log".to_string()),
                        ),
                        kv(
                            EVENT_NAME_COLUMN,
                            OtlpValue::StringValue("from-attr".to_string()),
                        ),
                    ],
                    event_name: "from-record".to_string(),
                    ..Default::default()
                },
                LogRecord::default(),
            ],
        );
        let mut scope_logs = request.resource_logs[0].scope_logs[0].clone();
        scope_logs.scope.as_mut().unwrap().attributes = vec![kv(
            SERVICE_NAME_COLUMN,
            OtlpValue::StringValue("from-scope".to_string()),
        )];
        scope_logs.log_records = vec![LogRecord::default()];
        request.resource_logs[0].scope_logs.push(scope_logs);
        let rows = parse_with_select(request, "service_name,event_name,host", None).unwrap();

        for column in [SERVICE_NAME_COLUMN, EVENT_NAME_COLUMN] {
            assert_eq!(
                rows.schema
                    .iter()
                    .filter(|schema| schema.column_name == column)
                    .count(),
                1
            );
        }
        assert_eq!(
            value_at(&rows, 0, SERVICE_NAME_COLUMN),
            Some(ValueData::StringValue("from-log".to_string()))
        );
        assert_eq!(
            value_at(&rows, 0, EVENT_NAME_COLUMN),
            Some(ValueData::StringValue("from-record".to_string()))
        );
        assert_eq!(
            value_at(&rows, 1, SERVICE_NAME_COLUMN),
            Some(ValueData::StringValue("from-resource".to_string()))
        );
        assert_eq!(
            value_at(&rows, 2, SERVICE_NAME_COLUMN),
            Some(ValueData::StringValue("from-scope".to_string()))
        );
    }

    #[test]
    fn test_non_scalar_resource_service_name_is_not_an_error() {
        let request = request_with_resource_and_logs(
            vec![kv(
                KEY_SERVICE_NAME,
                OtlpValue::ArrayValue(Default::default()),
            )],
            vec![LogRecord::default()],
        );
        let rows = parse_with_select(request, "", None).unwrap();

        assert_eq!(value_at(&rows, 0, SERVICE_NAME_COLUMN), None);
    }

    #[test]
    fn test_fresh_table_trace_flags_is_int32() {
        // Phase 1 of the unsigned -> signed transition: a fresh log table now
        // creates `trace_flags` as Int32. Existing tables keep UInt32 (covered
        // by the coercion test above); new tables start signed.
        let rows = parse_with_select(request_with_log_attrs(vec![]), "", None).unwrap();
        let idx = column_index(&rows, "trace_flags");

        assert_eq!(rows.schema[idx].datatype, ColumnDataType::Int32 as i32);
        assert_eq!(
            rows.rows[0].values[idx].value_data,
            Some(ValueData::I32Value(0))
        );
    }

    #[test]
    fn test_existing_uint32_trace_flags_keeps_type_and_coerces_int32_request() {
        // An existing UInt32 `trace_flags` column keeps its type when new
        // signed (Int32) ingest arrives, without an `ALTER`.
        let existing = existing_uint32_trace_flags_schema();

        let rows = parse_with_select(request_with_log_attrs(vec![]), "", Some(&existing)).unwrap();
        let idx = column_index(&rows, "trace_flags");

        assert_eq!(rows.schema[idx].datatype, ColumnDataType::Uint32 as i32);
        assert_eq!(
            rows.rows[0].values[idx].value_data,
            Some(ValueData::U32Value(0))
        );
    }

    #[test]
    fn test_existing_uint32_trace_flags_preserves_flag_bits() {
        // `trace_flags` is a bit field: the Int32 -> UInt32 coercion must keep
        // the exact bit pattern, including the sign bit.
        let existing = existing_uint32_trace_flags_schema();
        for flags in [256, 0x8000_0000] {
            let rows = parse_with_select(
                request_with_log_attrs_and_flags(vec![], flags),
                "",
                Some(&existing),
            )
            .unwrap();
            let idx = column_index(&rows, "trace_flags");

            assert_eq!(rows.schema[idx].datatype, ColumnDataType::Uint32 as i32);
            assert_eq!(
                rows.rows[0].values[idx].value_data,
                Some(ValueData::U32Value(flags))
            );
        }
    }

    #[test]
    fn test_existing_primary_key_updates_builtin_column_semantic_type() {
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("trace_id", ConcreteDataType::string_datatype()),
            ],
            &[1],
        );

        let rows = parse_with_select(request_with_log_attrs(vec![]), "", Some(&existing)).unwrap();
        let trace_id_idx = column_index(&rows, "trace_id");

        assert_eq!(
            rows.schema[trace_id_idx].semantic_type,
            SemanticType::Tag as i32
        );
    }

    #[test]
    fn test_existing_jsonb_column_keeps_binary_request_type() {
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("resource_attributes", ConcreteDataType::json_datatype()),
                column("trace_id", ConcreteDataType::string_datatype()),
            ],
            &[2],
        );
        let attrs = vec![kv("host", OtlpValue::IntValue(1))];
        let request = request_with_resource_and_logs(attrs.clone(), vec![LogRecord::default()]);
        let rows = parse_with_select(request, "", Some(&existing)).unwrap();
        let schema = &rows.schema[column_index(&rows, "resource_attributes")];
        assert_eq!(schema.datatype(), ColumnDataType::Binary);
        assert_eq!(
            schema.datatype_extension,
            Some(ColumnDataTypeExtension {
                type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary.into())),
            })
        );
        assert_eq!(
            value_at(&rows, 0, "resource_attributes"),
            Some(ValueData::BinaryValue(key_value_to_jsonb(attrs).to_vec()))
        );
        assert_eq!(
            rows.schema[column_index(&rows, "trace_id")].semantic_type(),
            SemanticType::Tag
        );
    }

    #[test]
    fn test_existing_string_primary_key_stringifies_selected_scalar_values() {
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("host", ConcreteDataType::string_datatype()),
            ],
            &[1],
        );
        let rows = parse_with_select(
            request_with_log_attrs(vec![kv("host", OtlpValue::IntValue(42))]),
            "host",
            Some(&existing),
        )
        .unwrap();
        let host_idx = column_index(&rows, "host");

        assert_eq!(
            rows.schema[host_idx].datatype,
            ColumnDataType::String as i32
        );
        assert_eq!(
            rows.schema[host_idx].semantic_type,
            SemanticType::Tag as i32
        );
        assert_eq!(
            rows.rows[0].values[host_idx].value_data,
            Some(ValueData::StringValue("42".to_string()))
        );
    }

    #[test]
    fn test_existing_string_field_stringifies_selected_scalar_values() {
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("host", ConcreteDataType::string_datatype()),
            ],
            &[],
        );
        let rows = parse_with_select(
            request_with_log_attrs(vec![kv("host", OtlpValue::IntValue(42))]),
            "host",
            Some(&existing),
        )
        .unwrap();
        let host_idx = column_index(&rows, "host");

        assert_eq!(
            rows.schema[host_idx].datatype,
            ColumnDataType::String as i32
        );
        assert_eq!(
            rows.schema[host_idx].semantic_type,
            SemanticType::Field as i32
        );
        assert_eq!(
            rows.rows[0].values[host_idx].value_data,
            Some(ValueData::StringValue("42".to_string()))
        );
    }

    #[test]
    fn test_existing_non_string_primary_key_rejects_incompatible_selected_value() {
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("host", ConcreteDataType::int64_datatype()),
            ],
            &[1],
        );
        let err = parse_with_select(
            request_with_log_attrs(vec![kv(
                "host",
                OtlpValue::StringValue("node-a".to_string()),
            )]),
            "host",
            Some(&existing),
        )
        .unwrap_err();

        assert!(
            err.to_string()
                .contains("failed to align log column 'host'")
        );
    }

    #[test]
    fn test_existing_timestamp_unit_is_respected() {
        let existing = existing_schema(
            vec![time_column(
                ConcreteDataType::timestamp_millisecond_datatype(),
            )],
            &[],
        );
        let rows = parse_with_select(request_with_log_attrs(vec![]), "", Some(&existing)).unwrap();

        assert_eq!(
            rows.schema[0].datatype,
            ColumnDataType::TimestampMillisecond as i32
        );
        assert_eq!(
            rows.rows[0].values[0].value_data,
            Some(ValueData::TimestampMillisecondValue(1234))
        );
    }

    #[test]
    fn test_missing_existing_primary_key_is_not_generated() {
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("host", ConcreteDataType::string_datatype()),
            ],
            &[1],
        );
        let rows = parse_with_select(request_with_log_attrs(vec![]), "", Some(&existing)).unwrap();

        assert!(
            !rows
                .schema
                .iter()
                .any(|schema| schema.column_name == "host")
        );
    }

    #[test]
    fn test_existing_table_keeps_new_generated_columns_as_fields() {
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("trace_id", ConcreteDataType::string_datatype()),
            ],
            &[1],
        );
        let rows = parse_with_select(
            request_with_log_attrs(vec![kv(
                "host",
                OtlpValue::StringValue("node-a".to_string()),
            )]),
            "host",
            Some(&existing),
        )
        .unwrap();
        let host_idx = column_index(&rows, "host");
        let scope_name_idx = column_index(&rows, "scope_name");

        assert_eq!(
            rows.schema[host_idx].semantic_type,
            SemanticType::Field as i32
        );
        assert_eq!(
            rows.schema[scope_name_idx].semantic_type,
            SemanticType::Field as i32
        );
        // Unmarked existing tables keep the legacy columns.
        for column in [
            SERVICE_NAME_COLUMN,
            EVENT_NAME_COLUMN,
            OBSERVED_TIMESTAMP_COLUMN,
        ] {
            assert!(
                rows.schema
                    .iter()
                    .all(|schema| schema.column_name != column)
            );
        }
    }

    #[test]
    fn test_existing_uint64_column_keeps_type_and_coerces_int64_request() {
        // An existing UInt64 column keeps its type when new signed (Int64)
        // ingest arrives, without an `ALTER`. The built-in models move to
        // signed while existing unsigned tables stay byte-for-byte unchanged.
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("counter", ConcreteDataType::uint64_datatype()),
            ],
            &[],
        );

        let rows = parse_with_select(
            request_with_log_attrs(vec![kv("counter", OtlpValue::IntValue(42))]),
            "counter",
            Some(&existing),
        )
        .unwrap();
        let idx = column_index(&rows, "counter");

        assert_eq!(rows.schema[idx].datatype, ColumnDataType::Uint64 as i32);
        assert_eq!(
            rows.rows[0].values[idx].value_data,
            Some(ValueData::U64Value(42))
        );
    }

    #[test]
    fn test_jsonb_extended_log_values_rejected() {
        for (value, expected_type) in [
            (
                JsonbValue::Number(JsonbNumber::Decimal64(jsonb::Decimal64 {
                    value: 123,
                    scale: 2,
                })),
                "DECIMAL",
            ),
            (JsonbValue::Binary(&[1, 2, 3]), "Binary"),
            (JsonbValue::Date(jsonb::Date { value: 0 }), "Date"),
            (
                JsonbValue::Timestamp(jsonb::Timestamp { value: 0 }),
                "Timestamp",
            ),
            (
                JsonbValue::TimestampTz(jsonb::TimestampTz {
                    value: 0,
                    offset: 0,
                }),
                "TimestampTz",
            ),
            (
                JsonbValue::Interval(jsonb::Interval {
                    months: 0,
                    days: 0,
                    micros: 0,
                }),
                "Interval",
            ),
        ] {
            let error = decide_column_schema_and_convert_value("attr", value, None, "logs")
                .expect_err("extended JSONB type must be rejected");
            assert!(matches!(error,
                Error::UnsupportedJsonDataTypeForTag { key, ty, .. }
                    if key == "attr" && ty == expected_type
            ));
        }
    }

    #[test]
    fn test_nan_double_becomes_null_vrl_value() {
        assert_eq!(
            any_value_to_vrl_value(OtlpValue::DoubleValue(f64::NAN)),
            VrlValue::Null
        );
        assert_eq!(
            any_value_to_vrl_value(OtlpValue::DoubleValue(1.5)),
            VrlValue::Float(NotNan::new(1.5).unwrap())
        );
    }

    #[test]
    fn test_jsonb_uint64_exceeding_i64_range_rejected() {
        // A JSON number that only fits in u64 must be rejected, not wrapped:
        // storing it as a negative i64 would silently corrupt the value. The
        // unsigned -> signed transition is only lossless for values that fit
        // the signed range.
        let err = jsonb_value_to_log_value_data(
            "counter",
            JsonbValue::Number(JsonbNumber::UInt64(u64::MAX)),
            false,
        )
        .unwrap_err();

        assert!(
            err.to_string()
                .contains("exceeds the i64 range supported by built-in log columns")
        );
    }

    #[test]
    fn test_existing_int64_column_rejects_numeric_string_value() {
        // Regression guard for the signed -> unsigned transition scope: even a
        // parseable numeric string must keep its pre-existing rejection when
        // targeting a non-String column. Only the signed -> unsigned integer
        // pairs gained coercion on this path, not the generic String ->
        // numeric ones.
        let existing = existing_schema(
            vec![
                time_column(ConcreteDataType::timestamp_nanosecond_datatype()),
                column("counter", ConcreteDataType::int64_datatype()),
            ],
            &[],
        );

        let err = parse_with_select(
            request_with_log_attrs(vec![kv(
                "counter",
                OtlpValue::StringValue("42".to_string()),
            )]),
            "counter",
            Some(&existing),
        )
        .unwrap_err();

        assert!(
            err.to_string()
                .contains("failed to align log column 'counter'")
        );
    }
}
