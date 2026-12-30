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

use ahash::HashMap as AHashMap;
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, ColumnSchema, RowInsertRequests, SemanticType};

use crate::error::Result;
use crate::otlp::trace::attributes::Attributes;
use crate::otlp::trace::span::TraceSpan;
use crate::otlp::trace::v1::{FixedTraceColumnIndexes, span_duration_nano};
use crate::otlp::trace::{
    RESOURCE_ATTRIBUTES_COLUMN, SCOPE_ATTRIBUTES_COLUMN, SERVICE_NAME_COLUMN,
    SPAN_ATTRIBUTES_COLUMN, SPAN_EVENTS_COLUMN, SPAN_LINKS_COLUMN,
};
use crate::row_writer::{self, MultiTableData, TableData};

// Preallocate for the fixed v2 schema: 3 timing columns, 3 span/trace IDs,
// 2 kind/name columns, 2 status columns, 1 trace state, 2 scope name/version
// columns, 1 service name, 3 JSON2 attribute columns, and 2 JSON event/link columns.
const APPROXIMATE_COLUMN_COUNT: usize = 19;

struct V2TraceColumnIndexes {
    span: FixedTraceColumnIndexes,
    service_name: usize,
    span_attributes: usize,
    scope_attributes: usize,
    resource_attributes: usize,
    span_events: usize,
    span_links: usize,
}

impl V2TraceColumnIndexes {
    fn resolve(writer: &mut TableData) -> Result<Self> {
        let span = FixedTraceColumnIndexes::resolve(writer)?;
        Ok(Self {
            span,
            service_name: writer.ensure_column(ColumnSchema {
                column_name: SERVICE_NAME_COLUMN.to_string(),
                datatype: ColumnDataType::String as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            })?,
            span_attributes: writer.ensure_column(row_writer::build_json2_column_schema(
                SPAN_ATTRIBUTES_COLUMN,
            )?)?,
            scope_attributes: writer.ensure_column(row_writer::build_json2_column_schema(
                SCOPE_ATTRIBUTES_COLUMN,
            )?)?,
            resource_attributes: writer.ensure_column(row_writer::build_json2_column_schema(
                RESOURCE_ATTRIBUTES_COLUMN,
            )?)?,
            span_events: writer
                .ensure_column(row_writer::build_json_column_schema(SPAN_EVENTS_COLUMN))?,
            span_links: writer
                .ensure_column(row_writer::build_json_column_schema(SPAN_LINKS_COLUMN))?,
        })
    }
}

/// Converts trace spans into row insert requests for the main v2 trace table.
pub(super) fn v2_to_grpc_main_insert_requests(
    spans: &[TraceSpan],
    table_name: &str,
) -> Result<(RowInsertRequests, usize)> {
    let mut tables = MultiTableData::default();
    tables.add_table_data(table_name, build_trace_table_data(spans)?);
    Ok(tables.into_row_insert_requests())
}

#[derive(Default)]
struct Json2AttrCache {
    scope: AttrSlot,
    resource: AttrSlot,
}

#[derive(Default)]
struct AttrSlot {
    last: Option<(*const Attributes, ValueData)>,
    others: Option<AHashMap<*const Attributes, ValueData>>,
}

impl AttrSlot {
    fn encode(&mut self, attrs: &Attributes) -> Result<ValueData> {
        let key = std::ptr::from_ref(attrs);
        if let Some((previous, value)) = &self.last
            && *previous == key
        {
            return Ok(value.clone());
        }
        let value = match self.others.as_mut().and_then(|map| map.remove(&key)) {
            Some(value) => value,
            None => row_writer::encode_json2(attrs)?,
        };
        if let Some((previous, old)) = self.last.replace((key, value.clone())) {
            self.others.get_or_insert_default().insert(previous, old);
        }
        Ok(value)
    }
}

/// Builds the fixed row-oriented payload for the main v2 trace table.
fn build_trace_table_data(spans: &[TraceSpan]) -> Result<TableData> {
    let mut writer = TableData::new(APPROXIMATE_COLUMN_COUNT, spans.len());
    if spans.is_empty() {
        return Ok(writer);
    }
    let columns = V2TraceColumnIndexes::resolve(&mut writer)?;
    // The borrowed spans keep every attribute pointer (including static EMPTY) live.
    let mut cache = (spans.len() > 1).then(Json2AttrCache::default);
    for span in spans {
        write_span_to_row(&mut writer, span, &columns, cache.as_mut())?;
    }
    Ok(writer)
}

fn write_span_to_row(
    writer: &mut TableData,
    span: &TraceSpan,
    columns: &V2TraceColumnIndexes,
    mut cache: Option<&mut Json2AttrCache>,
) -> Result<()> {
    let (start, end) = span.timestamps_nano()?;
    let mut row = writer.alloc_one_row();

    for (index, value) in [
        (
            columns.span.timestamp,
            Some(ValueData::TimestampNanosecondValue(start)),
        ),
        (
            columns.span.timestamp_end,
            Some(ValueData::TimestampNanosecondValue(end)),
        ),
        (
            columns.span.duration_nano,
            Some(ValueData::I64Value(span_duration_nano(start, end))),
        ),
        (
            columns.span.parent_span_id,
            span.parent_span_id.clone().map(ValueData::StringValue),
        ),
        (
            columns.span.trace_id,
            Some(ValueData::StringValue(span.trace_id.clone())),
        ),
        (
            columns.span.span_id,
            Some(ValueData::StringValue(span.span_id.clone())),
        ),
        (
            columns.span.span_kind,
            Some(ValueData::StringValue(span.span_kind.clone())),
        ),
        (
            columns.span.span_name,
            Some(ValueData::StringValue(span.span_name.clone())),
        ),
        (
            columns.span.span_status_code,
            Some(ValueData::StringValue(span.span_status_code.clone())),
        ),
        (
            columns.span.span_status_message,
            Some(ValueData::StringValue(span.span_status_message.clone())),
        ),
        (
            columns.span.trace_state,
            Some(ValueData::StringValue(span.trace_state.clone())),
        ),
        (
            columns.span.scope_name,
            Some(ValueData::StringValue(span.scope_name.clone())),
        ),
        (
            columns.span.scope_version,
            Some(ValueData::StringValue(span.scope_version.clone())),
        ),
        (
            columns.service_name,
            span.service_name.clone().map(ValueData::StringValue),
        ),
        (
            columns.span_attributes,
            Some(row_writer::encode_json2(&span.span_attributes)?),
        ),
        (
            columns.scope_attributes,
            Some(match cache.as_deref_mut() {
                Some(cache) => cache.scope.encode(span.scope_attributes.as_ref())?,
                None => row_writer::encode_json2(span.scope_attributes.as_ref())?,
            }),
        ),
        (
            columns.resource_attributes,
            Some(match cache {
                Some(cache) => cache.resource.encode(span.resource_attributes.as_ref())?,
                None => row_writer::encode_json2(span.resource_attributes.as_ref())?,
            }),
        ),
        (
            columns.span_events,
            Some(ValueData::BinaryValue(
                jsonb::Value::from(span.span_events.clone()).to_vec(),
            )),
        ),
        (
            columns.span_links,
            Some(ValueData::BinaryValue(
                jsonb::Value::from(span.span_links.clone()).to_vec(),
            )),
        ),
    ] {
        row[index].value_data = value;
    }

    writer.add_row(row);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::otlp::trace::span::parse_span;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};

    #[test]
    fn test_shared_json2_attributes_match_uncached_rows() {
        let attrs = |n| {
            Attributes::from(vec![KeyValue {
                key: "id".into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::IntValue(n)),
                }),
                ..Default::default()
            }])
            .into()
        };
        let a = attrs(1);
        let b = attrs(2);
        let empty = Attributes::from(Vec::new()).into();
        let spans = [
            (&a, &b),
            (&a, &b),
            (&a, &a),
            (&b, &empty),
            (&empty, &empty),
            (&a, &b),
        ]
        .map(|(resource, scope)| parse_span(None, resource, "", "", scope, Default::default()));
        let rows = build_trace_table_data(&spans).unwrap().into_rows();
        for (span, row) in spans.iter().zip(&rows.rows) {
            let single = build_trace_table_data(std::slice::from_ref(span))
                .unwrap()
                .into_rows();
            assert_eq!(rows.schema, single.schema);
            assert_eq!(row, &single.rows[0]);
        }
    }
}
