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

//! Measures reading JSON2 fields from written rows, alone and with building the JSON2 column.

use std::hint::black_box;
use std::sync::Arc;

use api::helper::encode_json_value;
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, ColumnSchema as PbColumnSchema, Mutation, OpType, Row, Rows, Value};
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
use datatypes::json::JsonSettings;
use datatypes::json::value::JsonVariant;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use datatypes::types::json_type::JsonNativeType;
use mito_codec::key_values::KeyValues;
use mito_codec::test_util::TestRegionMetadataBuilder;
use store_api::metadata::{RegionMetadata, RegionMetadataBuilder};

/// Builds a region with a timestamp `ts` and an auto-expanding JSON2 field `v0`.
fn build_metadata() -> RegionMetadata {
    let mut metadata = TestRegionMetadataBuilder::default().num_tags(0).build();
    let mut schema = ColumnSchema::new(
        "v0",
        ConcreteDataType::json2(JsonNativeType::Object(Default::default())),
        true,
    );
    schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
        JsonSettings::new_v2(),
    ))));
    metadata.column_metadatas[1].column_schema = schema;
    RegionMetadataBuilder::from_existing(metadata)
        .build()
        .unwrap()
}

fn log_event(row: usize) -> JsonVariant {
    let service: JsonVariant = [("name", "checkout"), ("version", "1.42.0")].into();
    let http: JsonVariant = [
        ("method", JsonVariant::from("POST")),
        ("status", 200i64.into()),
        ("latency_ms", (row as f64 / 8.0).into()),
    ]
    .into();
    [
        ("level", JsonVariant::from("info")),
        ("message", format!("request {row} finished").into()),
        ("attempt", 1i64.into()),
        ("service", service),
        ("http", http),
        ("tags", ["canary", "eu-west"].into()),
    ]
    .into()
}

fn build_mutation(num_rows: usize) -> Mutation {
    let column = |name: &str, datatype: ColumnDataType| PbColumnSchema {
        column_name: name.to_string(),
        datatype: datatype as i32,
        ..Default::default()
    };
    let rows = (0..num_rows)
        .map(|row| Row {
            values: vec![
                Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(row as i64)),
                },
                Value {
                    value_data: Some(ValueData::JsonValue(encode_json_value(
                        log_event(row).into(),
                    ))),
                },
            ],
        })
        .collect();
    Mutation {
        op_type: OpType::Put as i32,
        sequence: 0,
        rows: Some(Rows {
            schema: vec![
                column("ts", ColumnDataType::TimestampMillisecond),
                column("v0", ColumnDataType::Json),
            ],
            rows,
        }),
        write_hint: None,
    }
}

fn bench_json2_fields(c: &mut Criterion) {
    let metadata = build_metadata();
    let schema = &metadata.column_metadatas[1].column_schema;

    let mut group = c.benchmark_group("json2_fields");
    for num_rows in [1, 1024] {
        let mutation = build_mutation(num_rows);
        group.throughput(Throughput::Elements(num_rows as u64));
        group.bench_function(BenchmarkId::new("read", num_rows), |b| {
            b.iter_batched(
                || mutation.clone(),
                |mutation| {
                    let key_values = KeyValues::new(&metadata, mutation).unwrap();
                    for kv in key_values.iter() {
                        kv.fields().for_each(|field| {
                            black_box(field);
                        });
                    }
                    key_values
                },
                BatchSize::LargeInput,
            )
        });
        group.bench_function(BenchmarkId::new("read_and_build", num_rows), |b| {
            b.iter_batched(
                || mutation.clone(),
                |mutation| {
                    let key_values = KeyValues::new(&metadata, mutation).unwrap();
                    let mut builder = schema.create_mutable_vector_for_write(num_rows);
                    for kv in key_values.iter() {
                        kv.fields().for_each(|field| builder.push_value_ref(&field));
                    }
                    (key_values, builder.to_vector())
                },
                BatchSize::LargeInput,
            )
        });
    }
    group.finish();
}

criterion_group!(benches, bench_json2_fields);
criterion_main!(benches);
