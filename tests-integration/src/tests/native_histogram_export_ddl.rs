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

use std::sync::Arc;

use api::v1::column_def::try_as_column_def;
use api::v1::greptime_request::Request;
use api::v1::{CreateTableExpr, DdlRequest};
use common_query::OutputData;
use common_query::native_histogram::{
    encode_native_histogram_array_to_json, native_histogram_value_type,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datatypes::arrow::array::{ArrayRef, AsArray, StringArray, TimestampMillisecondArray};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use frontend::instance::Instance;
use servers::query_handler::grpc::GrpcQueryHandler;
use session::context::QueryContext;
use tests_integration::standalone::GreptimeDbStandaloneBuilder;
use tests_integration::test_util::{execute_sql as sql, try_execute_sql};
use url::Url;

async fn create_metric(instance: &Arc<Instance>, name: &str, option: (&str, &str), scalar: bool) {
    let mut columns = vec![
        ColumnSchema::new(
            "greptime_timestamp",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "greptime_native_histogram",
            native_histogram_value_type().clone(),
            true,
        ),
    ];
    if scalar {
        columns.insert(
            1,
            ColumnSchema::new("greptime_value", ConcreteDataType::float64_datatype(), true),
        );
    }
    let expr = CreateTableExpr {
        catalog_name: "greptime".into(),
        schema_name: "public".into(),
        table_name: name.into(),
        column_defs: columns
            .iter()
            .map(|c| try_as_column_def(c, false).unwrap())
            .collect(),
        time_index: "greptime_timestamp".into(),
        table_options: [(option.0.into(), option.1.into())].into(),
        engine: "metric".into(),
        ..Default::default()
    };
    GrpcQueryHandler::do_query(
        instance.as_ref(),
        Request::Ddl(DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::CreateTable(expr)),
        }),
        QueryContext::arc(),
    )
    .await
    .unwrap();
}

async fn histograms(instance: &Arc<Instance>, name: &str) -> Vec<Option<String>> {
    let output = sql(
        instance,
        &format!("SELECT greptime_native_histogram FROM {name} ORDER BY greptime_timestamp"),
    )
    .await;
    let OutputData::Stream(stream) = output.data else {
        panic!("expected query stream")
    };
    let batches = common_recordbatch::util::collect_batches(stream)
        .await
        .unwrap();
    let mut result = vec![];
    for batch in batches.iter() {
        let strings = encode_native_histogram_array_to_json(batch.column(0).as_struct()).unwrap();
        result.extend(strings.iter().map(|s| s.map(str::to_owned)));
    }
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn physical_like_and_null_exports() {
    let standalone = GreptimeDbStandaloneBuilder::new("native_histogram_export_ddl")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let dir = tempfile::tempdir_in(common_test_util::find_workspace_path(".")).unwrap();
    sql(instance, "CREATE TABLE ordinary_src (
        host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v INT DEFAULT 7 COMMENT 'reading', msg STRING FULLTEXT INDEX
    ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm') WITH ('comment'='measurements')").await;
    sql(instance, "CREATE TABLE ordinary_dst LIKE ordinary_src").await;
    let original = sql(instance, "SHOW CREATE TABLE ordinary_src")
        .await
        .data
        .pretty_print()
        .await;
    let cloned = sql(instance, "SHOW CREATE TABLE ordinary_dst")
        .await
        .data
        .pretty_print()
        .await;
    assert_eq!(original.replace("ordinary_src", "ordinary_dst"), cloned);

    let physical = ("physical_metric_table", "true");
    create_metric(instance, "metrics", physical, true).await;
    create_metric(instance, "single_field", physical, false).await;
    create_metric(
        instance,
        "samples_hist",
        ("on_physical_table", "metrics"),
        false,
    )
    .await;
    for name in ["metrics", "single_field"] {
        sql(instance, &format!("CREATE TABLE cloned_{name} LIKE {name}")).await;
        assert!(
            histograms(instance, &format!("cloned_{name}"))
                .await
                .is_empty()
        );
    }
    let err = try_execute_sql(
        instance,
        "CREATE TABLE conflicting_tag (
        greptime_timestamp TIMESTAMP TIME INDEX, greptime_value DOUBLE,
        greptime_native_histogram STRING PRIMARY KEY
    ) ENGINE=metric WITH (on_physical_table='cloned_metrics')",
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err:?}").contains("greptime_native_histogram"),
        "{err:?}"
    );

    sql(instance, "CREATE TABLE scalar_samples (greptime_timestamp TIMESTAMP TIME INDEX, greptime_value DOUBLE)
        ENGINE=metric WITH (on_physical_table='cloned_metrics')").await;
    sql(instance, "INSERT INTO scalar_samples VALUES (1000, 42)").await;
    for format in ["csv", "json"] {
        let name = format!("nulls_{format}");
        sql(instance, &format!("CREATE TABLE {name} LIKE samples_hist")).await;
        for (source, rows) in [("samples_hist", 0), ("cloned_metrics", 1)] {
            let uri = Url::from_file_path(dir.path().join(format!("{source}.{format}"))).unwrap();
            let exported = sql(
                instance,
                &format!("COPY {source} TO '{uri}' WITH (FORMAT='{format}')"),
            )
            .await;
            assert!(matches!(exported.data, OutputData::AffectedRows(n) if n == rows));
            let imported = sql(
                instance,
                &format!("COPY {name} FROM '{uri}' WITH (FORMAT='{format}')"),
            )
            .await;
            assert!(matches!(imported.data, OutputData::AffectedRows(n) if n == rows));
        }
        assert_eq!(histograms(instance, &name).await, vec![None]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_like_and_copy_round_trip() {
    let standalone = GreptimeDbStandaloneBuilder::new("native_histogram_round_trip")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let dir = tempfile::tempdir_in(common_test_util::find_workspace_path(".")).unwrap();
    create_metric(instance, "metrics", ("physical_metric_table", "true"), true).await;
    create_metric(
        instance,
        "samples_hist",
        ("on_physical_table", "metrics"),
        false,
    )
    .await;
    let count = (1i64 << 54) + 7;
    let mut input = String::new();
    for (ts, sum) in [(1000, "StaleNaN"), (2000, "NaN")] {
        let histogram = serde_json::json!({
            "schema": 1, "zero_threshold": 0.001, "sum": sum, "reset_hint": 2, "start_timestamp": ts - 1,
            "custom_values": [], "positive_span_offsets": [0], "positive_span_lengths": [1],
            "negative_span_offsets": [], "negative_span_lengths": [],
            "count_i64": count, "zero_count_i64": 0, "positive_buckets_i64": [count], "negative_buckets_i64": [],
            "count_f64": null, "zero_count_f64": null, "positive_buckets_f64": [], "negative_buckets_f64": []
        });
        let row = serde_json::json!({"greptime_timestamp": ts, "greptime_native_histogram": histogram.to_string()});
        input.push_str(&format!("{row}\n"));
    }
    let seed = dir.path().join("seed.json");
    std::fs::write(&seed, input).unwrap();
    let uri = Url::from_file_path(seed).unwrap();
    sql(
        instance,
        &format!("COPY samples_hist FROM '{uri}' WITH (FORMAT='json')"),
    )
    .await;
    let expected = histograms(instance, "samples_hist").await;
    assert_eq!(expected.len(), 2);
    assert!(expected[0].as_ref().unwrap().contains("StaleNaN"));
    assert!(expected[1].as_ref().unwrap().contains(r#""NaN""#));
    assert!(expected[0].as_ref().unwrap().contains(&count.to_string()));

    for format in ["csv", "json", "parquet"] {
        let path = dir.path().join(format!("export.{format}"));
        let uri = Url::from_file_path(&path).unwrap();
        let name = format!("restored_{format}");
        sql(instance, &format!("CREATE TABLE {name} LIKE samples_hist")).await;
        let source = if format == "json" {
            "(SELECT greptime_native_histogram, greptime_timestamp FROM samples_hist)"
        } else {
            "samples_hist"
        };
        sql(
            instance,
            &format!("COPY {source} TO '{uri}' WITH (FORMAT='{format}')"),
        )
        .await;
        if format == "parquet" {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
                    .unwrap();
            let field = reader
                .schema()
                .field_with_name("greptime_native_histogram")
                .unwrap();
            assert_eq!(
                field.data_type(),
                &common_query::native_histogram::native_histogram_arrow_type()
            );
        }
        sql(
            instance,
            &format!("COPY {name} FROM '{uri}' WITH (FORMAT='{format}')"),
        )
        .await;
        assert_eq!(histograms(instance, &name).await, expected);
        if format == "csv" {
            let csv = std::fs::read_to_string(&path).unwrap();
            let mut lines = csv.lines();
            let header = lines.next().unwrap();
            let first = lines.next().unwrap();
            let second = lines.next().unwrap();
            let malformed = first.replace('{', "!");
            let invalid = first.replace(&count.to_string(), "-1");
            std::fs::write(
                &path,
                format!("{header}\n{first}\n{malformed}\n{invalid}\n{second}\n"),
            )
            .unwrap();
            sql(instance, "CREATE TABLE tolerant LIKE samples_hist").await;
            let err = try_execute_sql(
                instance,
                &format!("COPY tolerant FROM '{uri}' WITH (FORMAT='csv')"),
            )
            .await
            .unwrap_err();
            assert!(
                format!("{err:?}").contains("invalid native histogram"),
                "{err:?}"
            );
            let output = sql(
                instance,
                &format!("COPY tolerant FROM '{uri}' WITH (FORMAT='csv', skip_bad_records='true')"),
            )
            .await;
            assert!(matches!(output.data, OutputData::AffectedRows(2)));
            assert_eq!(histograms(instance, "tolerant").await, expected);

            let placeholder = if header.starts_with("greptime_timestamp") {
                "1970-01-01T00:00:01,0"
            } else {
                "0,1970-01-01T00:00:01"
            };
            std::fs::write(&path, format!("{header}\n{placeholder}\n{second}\n")).unwrap();
            sql(instance, "CREATE TABLE sampled LIKE samples_hist").await;
            let copy = |skip| {
                format!(
                    "COPY sampled FROM '{uri}' WITH (FORMAT='csv', schema_infer_max_record='1', skip_bad_records='{skip}')"
                )
            };
            let err = try_execute_sql(instance, &copy(false)).await.unwrap_err();
            assert!(
                format!("{err:?}").contains("Schema datatypes not match"),
                "{err:?}"
            );
            assert!(histograms(instance, "sampled").await.is_empty());

            let output = sql(instance, &copy(true)).await;
            assert!(matches!(output.data, OutputData::AffectedRows(1)));
            assert_eq!(histograms(instance, "sampled").await, expected[1..]);
        } else if format == "parquet" {
            let mixed = tempfile::tempdir_in(dir.path()).unwrap();
            std::fs::copy(&path, mixed.path().join("01.parquet")).unwrap();
            let batch = RecordBatch::try_from_iter([
                (
                    "greptime_timestamp",
                    Arc::new(TimestampMillisecondArray::from(vec![3000])) as ArrayRef,
                ),
                (
                    "greptime_native_histogram",
                    Arc::new(StringArray::from(vec![expected[0].as_deref()])) as ArrayRef,
                ),
            ])
            .unwrap();
            let file = std::fs::File::create(mixed.path().join("02.parquet")).unwrap();
            let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();

            let uri = Url::from_directory_path(mixed.path()).unwrap();
            sql(instance, "CREATE TABLE mixed_hist LIKE samples_hist").await;
            let err = try_execute_sql(
                instance,
                &format!("COPY mixed_hist FROM '{uri}' WITH (FORMAT='parquet')"),
            )
            .await
            .unwrap_err();
            assert!(
                format!("{err:?}").contains("Schema datatypes not match"),
                "{err:?}"
            );
            assert!(histograms(instance, "mixed_hist").await.is_empty());
        }
    }
}
