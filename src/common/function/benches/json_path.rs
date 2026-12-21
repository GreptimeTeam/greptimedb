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

//! Batch-level SQL/JSON evaluation after JSON2 scan reconstruction. The rows
//! case measures production of the match lists, not DataFusion's UNNEST.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{BinaryViewArray, StringViewArray};
use arrow_schema::Field;
use common_function::function_registry::FUNCTION_REGISTRY;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use datafusion_common::ScalarValue;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs};
use jsonb::OwnedJsonb;
use serde_json::json;

const ROWS: usize = 128;

fn traces(count: usize) -> ColumnarValue {
    let spans = (0..count)
        .map(|i| json!({"name": format!("span-{i}"), "duration": i, "status": "ok"}))
        .collect::<Vec<_>>();
    let trace = json!({"resource": {"service": {"name": "frontend"}}, "spans": spans});
    let doc = trace.to_string().parse::<OwnedJsonb>().unwrap();
    let docs = BinaryViewArray::from_iter_values(std::iter::repeat_n(doc.as_ref(), ROWS));
    ColumnarValue::Array(Arc::new(docs))
}

fn bench_paths(c: &mut Criterion) {
    let mut group = c.benchmark_group("json_path");
    group.throughput(Throughput::Elements(ROWS as u64));
    for count in [8, 128] {
        let docs = traces(count);
        for (case, name, path) in [
            ("exact", "json_path_query_first", "$.resource.service.name"),
            (
                "dynamic",
                "json_path_query_first",
                "$.resource.service.name",
            ),
            ("indexed", "json_path_query_first", "$.spans[0].name"),
            ("recursive", "json_path_query_array", "strict $.**.name"),
            ("match", "json_path_match", "$.spans[*].duration >= $min"),
            ("first", "json_path_query_first", "$.spans[*].name"),
            (
                "exists",
                "json_path_exists",
                "$.spans[*] ? (@.duration >= $min)",
            ),
            ("array", "json_path_query_array", "$.spans[*].name"),
            ("rows", "json_path_query", "$.spans[*].name"),
            (
                "filter",
                "json_path_query",
                "$.spans[*] ? (@.duration >= $min).name",
            ),
        ] {
            let func = FUNCTION_REGISTRY
                .get_function(name)
                .unwrap()
                .provide(Default::default());
            let paths = if case == "dynamic" {
                let values = [path, "$.spans[0].name"].into_iter().cycle().take(ROWS);
                ColumnarValue::Array(Arc::new(StringViewArray::from_iter_values(values)))
            } else {
                ColumnarValue::Scalar(ScalarValue::from(path))
            };
            let mut args = vec![docs.clone(), paths];
            if path.contains("$min") {
                let vars = r#"{"min":1}"#.parse::<OwnedJsonb>().unwrap();
                args.push(ColumnarValue::Scalar(ScalarValue::BinaryView(Some(
                    vars.as_ref().to_vec(),
                ))));
            }
            let types = args
                .iter()
                .map(ColumnarValue::data_type)
                .collect::<Vec<_>>();
            let return_field = Arc::new(Field::new(name, func.return_type(&types).unwrap(), true));
            let arg_fields = types
                .into_iter()
                .map(|ty| Arc::new(Field::new("", ty, false)))
                .collect::<Vec<_>>();
            let config_options = Arc::default();
            group.bench_function(BenchmarkId::new(case, count), |b| {
                b.iter(|| {
                    black_box(
                        func.invoke_with_args(ScalarFunctionArgs {
                            args: args.clone(),
                            arg_fields: arg_fields.clone(),
                            number_rows: ROWS,
                            return_field: Arc::clone(&return_field),
                            config_options: Arc::clone(&config_options),
                        })
                        .unwrap(),
                    )
                });
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_paths);
criterion_main!(benches);
