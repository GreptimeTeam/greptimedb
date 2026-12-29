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

//! Imports incremental snapshots (manifest version 3).
//!
//! No command writes them yet, so the tests build one from two plain exports.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use frontend::instance::Instance;
use serde_json::{Value, json};
use servers::interceptor::{SqlQueryInterceptor, SqlQueryInterceptorRef};
use session::context::QueryContextRef;
use sql::statements::copy::{Copy, CopyDatabase};
use sql::statements::statement::Statement;
use tests_integration::standalone::GreptimeDbStandaloneBuilder;
use tests_integration::test_util::execute_sql;

use crate::export_logical_tables::{export_http, run_data_cli, values};

const TABLES: [&str; 4] = ["audit", "cpu", "late_audit", "late_cpu"];

/// Replaces the manifest when the target receives the first `COPY DATABASE FROM`.
struct ChangeSnapshot {
    path: PathBuf,
    manifest: Mutex<Option<Value>>,
}

impl SqlQueryInterceptor for ChangeSnapshot {
    type Error = frontend::error::Error;

    fn pre_execute(
        &self,
        statement: Option<&Statement>,
        _plan: Option<&datafusion_expr::LogicalPlan>,
        _ctx: QueryContextRef,
    ) -> Result<(), Self::Error> {
        if let Some(Statement::Copy(Copy::CopyDatabase(CopyDatabase::From(_)))) = statement
            && let Some(manifest) = self.manifest.lock().unwrap().take()
        {
            std::fs::write(&self.path, manifest.to_string()).unwrap();
        }
        Ok(())
    }
}

async fn create_tables(instance: &Arc<Instance>, prefix: &str) {
    execute_sql(
        instance,
        &format!("CREATE TABLE {prefix}audit (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX)"),
    )
    .await;
    execute_sql(
        instance,
        &format!("CREATE TABLE {prefix}cpu (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) ENGINE = metric WITH ('on_physical_table' = 'phy')"),
    )
    .await;
}

/// Writes a row for each table into the hour `hour`.
async fn insert(instance: &Arc<Instance>, tables: &[&str], hour: i64) {
    for table in tables {
        let ts = hour * 3_600_000 + 1;
        execute_sql(
            instance,
            &format!("INSERT INTO {table} (host, val, ts) VALUES ('h{hour}', {hour}, {ts})"),
        )
        .await;
    }
}

/// Exports the first two hours in chunks of one hour.
async fn export(addr: &str, path: &Path, packed: bool) {
    let uri = url::Url::from_directory_path(path).unwrap();
    let mut args = vec![
        "export-v2",
        "create",
        "--addr",
        addr,
        "--to",
        uri.as_str(),
        "--schemas",
        "public",
        "--start-time",
        "1970-01-01T00:00:00Z",
        "--end-time",
        "1970-01-01T02:00:00Z",
        "--chunk-time-window",
        "1h",
        "--no-proxy",
        "--progress",
        "never",
    ];
    if packed {
        args.push("--pack-metric-data");
    }
    run_data_cli(&args).await.unwrap();
}

/// Builds the snapshot that a second run leaves when it keeps chunk 1 and
/// replaces chunk 2 by chunk 3, with a third run in progress.
fn build_incremental_snapshot(first: &Path, second: &Path, target: &Path) -> Value {
    std::fs::create_dir_all(target.join("data/public")).unwrap();
    std::fs::create_dir_all(target.join("schema")).unwrap();
    for (from, to) in [
        (first.join("data/public/1"), "data/public/1"),
        (second.join("data/public/2"), "data/public/3"),
        (second.join("schema"), "schema/2"),
    ] {
        std::fs::rename(from, target.join(to)).unwrap();
    }

    let read = |path: &Path| -> Value {
        serde_json::from_slice(&std::fs::read(path.join("manifest.json")).unwrap()).unwrap()
    };
    let mut manifest = read(second);
    manifest["version"] = json!(3);
    manifest["chunks"][0] = read(first)["chunks"][0].clone();
    let replaced = &mut manifest["chunks"][1];
    replaced["id"] = json!(3);
    for file in replaced["files"].as_array_mut().unwrap() {
        *file = json!(
            file.as_str()
                .unwrap()
                .replace("data/public/2/", "data/public/3/")
        );
    }
    let time_range = replaced["time_range"].clone();
    manifest["schema_id"] = json!(2);
    manifest["incremental"] = json!({
        "chunk_time_window_secs": 3600,
        "next_chunk_id": 5,
        "regions": {},
        "dropped_columns": {},
        "pending": {
            "range_end": "1970-01-01T02:00:00Z",
            "schema_id": 3,
            "regions": {},
            "dropped_columns": {},
            "chunks": [{ "id": 4, "time_range": time_range, "replaces": [3] }]
        }
    });
    manifest
}

async fn import(
    snapshot: &Path,
    manifest: &Value,
    changed: Option<Value>,
    expected: &[Vec<Vec<datatypes::value::Value>>],
) -> Result<(), String> {
    let path = snapshot.join("manifest.json");
    std::fs::write(&path, manifest.to_string()).unwrap();
    let plugins = common_base::Plugins::new();
    plugins.insert::<SqlQueryInterceptorRef<frontend::error::Error>>(Arc::new(ChangeSnapshot {
        path,
        manifest: Mutex::new(changed.clone()),
    }));
    let target = GreptimeDbStandaloneBuilder::new("import_v2_incremental_target")
        .with_plugin(plugins)
        .build()
        .await;
    let (addr, server) = export_http(target.fe_instance().clone()).await;
    let state_dir = tempfile::tempdir().unwrap();
    let state = state_dir.path().join("state.json");
    let uri = url::Url::from_directory_path(snapshot).unwrap();
    let result = run_data_cli(&[
        "import-v2",
        "--addr",
        &addr,
        "--from",
        uri.as_str(),
        "--state-path",
        state.to_str().unwrap(),
        "--no-proxy",
        "--progress",
        "never",
    ])
    .await;
    server.abort();

    if let Some(changed) = changed {
        let current = std::fs::read(snapshot.join("manifest.json")).unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&current).unwrap(), changed);
    }
    assert_eq!(state.exists(), result.is_err());
    for (table, expected) in TABLES.iter().zip(expected) {
        let query = format!("SELECT host, val, ts FROM {table} ORDER BY ts");
        assert_eq!(&values(target.fe_instance(), &query).await, expected);
    }
    result.map_err(|error| error.to_string())
}

async fn incremental_snapshot_roundtrip(packed: bool) {
    let dir = tempfile::tempdir_in(common_test_util::find_workspace_path(".")).unwrap();
    let [first, second, snapshot] =
        ["first", "second", "snapshot"].map(|name| dir.path().join(name));

    let source = GreptimeDbStandaloneBuilder::new("import_v2_incremental_source")
        .build()
        .await;
    let instance = source.fe_instance();
    let (addr, server) = export_http(instance.clone()).await;
    execute_sql(
        instance,
        "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE = metric WITH ('physical_metric_table' = '')",
    )
    .await;
    create_tables(instance, "").await;
    insert(instance, &["audit", "cpu"], 0).await;
    export(&addr, &first, packed).await;
    // Chunk 1 is kept, so it lacks the tables that are created after it.
    create_tables(instance, "late_").await;
    insert(instance, &TABLES, 1).await;
    export(&addr, &second, packed).await;
    server.abort();

    let mut expected = Vec::new();
    for table in TABLES {
        let query = format!("SELECT host, val, ts FROM {table} ORDER BY ts");
        expected.push(values(instance, &query).await);
    }
    assert_eq!(
        expected.iter().map(Vec::len).collect::<Vec<_>>(),
        [2, 2, 1, 1]
    );

    let manifest = build_incremental_snapshot(&first, &second, &snapshot);
    std::fs::write(snapshot.join("manifest.json"), manifest.to_string()).unwrap();
    let uri = url::Url::from_directory_path(&snapshot).unwrap();
    run_data_cli(&["export-v2", "verify", "--snapshot", uri.as_str()])
        .await
        .unwrap();

    import(&snapshot, &manifest, None, &expected).await.unwrap();

    let mut appended = manifest.clone();
    appended["incremental"]["pending"] = Value::Null;
    let mut chunk = manifest["chunks"][1].clone();
    chunk["id"] = json!(4);
    appended["chunks"].as_array_mut().unwrap().push(chunk);
    import(&snapshot, &manifest, Some(appended.clone()), &expected)
        .await
        .unwrap();

    let mut replaced = appended;
    replaced["chunks"].as_array_mut().unwrap().remove(1);
    let error = import(&snapshot, &manifest, Some(replaced), &expected)
        .await
        .unwrap_err();
    assert!(error.contains("no longer lists chunks [3]"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_snapshot_default_layout_roundtrip() {
    incremental_snapshot_roundtrip(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_snapshot_packed_layout_roundtrip() {
    incremental_snapshot_roundtrip(true).await;
}
