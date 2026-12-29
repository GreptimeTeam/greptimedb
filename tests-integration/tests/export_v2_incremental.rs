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

//! Runs `export-v2 create --incremental` against a source that changes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use common_base::Plugins;
use common_datasource::object_store::LocalFileAccess;
use common_test_util::find_workspace_path;
use datatypes::value::Value;
use frontend::instance::Instance;
use servers::interceptor::{SqlQueryInterceptor, SqlQueryInterceptorRef};
use session::context::QueryContextRef;
use sql::statements::copy::{Copy, CopyDatabase, CopyTable};
use sql::statements::statement::Statement;
use tests_integration::cluster::{GreptimeDbCluster, GreptimeDbClusterBuilder};
use tests_integration::standalone::{GreptimeDbStandalone, GreptimeDbStandaloneBuilder};
use tests_integration::test_util::execute_sql;
use tokio::runtime::Handle;

use crate::export_logical_tables::{export_http, run_data_cli, values};

/// The exports that the source received, as `<table>@<chunk id>`, or as
/// `public@<chunk id>` for a whole schema.
#[derive(Default)]
struct Copies {
    received: Mutex<BTreeSet<String>>,
    /// An export that fails once.
    fail: Mutex<Option<String>>,
    /// Statements that change the source right before an export.
    before: Mutex<BTreeMap<String, Vec<&'static str>>>,
    instance: OnceLock<Arc<Instance>>,
}

impl SqlQueryInterceptor for Copies {
    type Error = frontend::error::Error;

    fn pre_execute(
        &self,
        statement: Option<&Statement>,
        _plan: Option<&datafusion_expr::LogicalPlan>,
        _ctx: QueryContextRef,
    ) -> Result<(), Self::Error> {
        let (name, location) = match statement {
            Some(Statement::Copy(Copy::CopyDatabase(CopyDatabase::To(copy)))) => {
                (&copy.database_name, &copy.location)
            }
            Some(Statement::Copy(Copy::CopyTable(CopyTable::To(copy)))) => {
                (&copy.table_name, &copy.location)
            }
            _ => return Ok(()),
        };
        let name = &name.0.last().unwrap().as_ident().unwrap().value;
        let (_, path) = location.split_once("/data/public/").unwrap();
        let export = format!("{name}@{}", path.split('/').next().unwrap());
        if self
            .fail
            .lock()
            .unwrap()
            .take_if(|fail| *fail == export)
            .is_some()
        {
            return operator::error::InvalidDatabaseExportSnafu {
                reason: "injected failure",
            }
            .fail()
            .map_err(Into::into);
        }
        let changes = self.before.lock().unwrap().remove(&export);
        for sql in changes.into_iter().flatten() {
            let change = execute_sql(self.instance.get().unwrap(), sql);
            tokio::task::block_in_place(|| Handle::current().block_on(change));
        }
        assert!(self.received.lock().unwrap().insert(export));
        Ok(())
    }
}

enum Deployment {
    Standalone(GreptimeDbStandalone),
    Distributed(GreptimeDbCluster),
}

struct Source {
    deployment: Deployment,
    addr: String,
    copies: Arc<Copies>,
    dir: tempfile::TempDir,
}

impl Source {
    async fn new(distributed: bool) -> Self {
        let name = "export_v2_incremental";
        let copies = Arc::new(Copies::default());
        let plugins = Plugins::new();
        plugins.insert::<SqlQueryInterceptorRef<frontend::error::Error>>(copies.clone());
        let workspace = find_workspace_path(".");
        let deployment = if distributed {
            Deployment::Distributed(
                GreptimeDbClusterBuilder::new(name)
                    .await
                    .with_datanodes(2)
                    .with_local_file_access(LocalFileAccess::sandboxed(&workspace).unwrap())
                    .with_frontend_plugins(plugins)
                    .build(false)
                    .await,
            )
        } else {
            Deployment::Standalone(
                GreptimeDbStandaloneBuilder::new(name)
                    .with_plugin(plugins)
                    .build()
                    .await,
            )
        };
        let mut source = Self {
            deployment,
            addr: String::new(),
            copies,
            dir: tempfile::tempdir_in(workspace).unwrap(),
        };
        source.addr = export_http(source.instance().clone()).await.0;
        let instance = source.instance().clone();
        assert!(source.copies.instance.set(instance).is_ok());
        source
    }

    fn instance(&self) -> &Arc<Instance> {
        match &self.deployment {
            Deployment::Standalone(standalone) => standalone.fe_instance(),
            Deployment::Distributed(cluster) => cluster.fe_instance(),
        }
    }

    async fn sql(&self, sql: &str) {
        execute_sql(self.instance(), sql).await;
    }

    async fn create(&self, tables: &[&str]) {
        for table in tables {
            self.sql(&format!(
                "CREATE TABLE {table} (host STRING PRIMARY KEY, val DOUBLE, note STRING, \
                 ts TIMESTAMP TIME INDEX)"
            ))
            .await;
        }
    }

    /// Changes the source right before it runs an export.
    fn change_before(&self, export: &str, statements: &[&'static str]) {
        let mut before = self.copies.before.lock().unwrap();
        before.insert(export.to_string(), statements.to_vec());
    }

    /// Writes a row at `<hour>:<minute>` and flushes it.
    async fn write(&self, table: &str, time: &str) {
        self.sql(&format!(
            "INSERT INTO {table} (host, val, ts) VALUES ('{time}', 1, '2026-11-01 {time}:00')"
        ))
        .await;
        // The rows of a logical table are in the regions of its physical table.
        let flushed = if ["requests", "errors"].contains(&table) {
            "phy"
        } else {
            table
        };
        self.sql(&format!("ADMIN FLUSH_TABLE('{flushed}')")).await;
    }

    fn path(&self) -> PathBuf {
        self.dir.path().join("snapshot")
    }

    fn uri(&self) -> String {
        url::Url::from_directory_path(self.path())
            .unwrap()
            .to_string()
    }

    /// Runs an export up to `<hour>:<minute>` and returns the exports that the
    /// source received.
    async fn export(&self, end: &str, args: &[&str]) -> Result<Vec<String>, String> {
        let end = format!("2026-11-01T{end}:00Z");
        let uri = self.uri();
        let mut command = vec![
            "export-v2",
            "create",
            "--addr",
            &self.addr,
            "--to",
            &uri,
            "--end-time",
            &end,
            "--no-proxy",
            "--progress",
            "never",
        ];
        command.extend(args);
        let result = run_data_cli(&command).await;
        let received = std::mem::take(&mut *self.copies.received.lock().unwrap());
        result.map_err(|error| format!("{error:?}"))?;
        Ok(received.into_iter().collect())
    }

    async fn verify(&self) -> Result<(), String> {
        run_data_cli(&["export-v2", "verify", "--snapshot", &self.uri()])
            .await
            .map_err(|error| error.to_string())
    }

    fn manifest(&self) -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(self.path().join("manifest.json")).unwrap()).unwrap()
    }

    /// Checks that the snapshot has exactly these chunk directories and one
    /// directory of schema files.
    fn assert_dirs(&self, chunks: &[&str]) {
        let names = |path: &str| -> BTreeSet<String> {
            std::fs::read_dir(self.path().join(path))
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect()
        };
        assert_eq!(
            names("data/public"),
            chunks.iter().map(ToString::to_string).collect()
        );
        assert_eq!(names("schema").len(), 1);
    }

    /// Reads the rows of the tables before `<hour>:<minute>`.
    async fn rows(&self, tables: &[&str], end: &str) -> Vec<Vec<Vec<Value>>> {
        rows(self.instance(), tables, end).await
    }

    /// Imports the snapshot into a new database and reads its rows.
    async fn import(&self, tables: &[&str]) -> Vec<Vec<Vec<Value>>> {
        let target = GreptimeDbStandaloneBuilder::new("export_v2_incremental_target")
            .build()
            .await;
        let (addr, server) = export_http(target.fe_instance().clone()).await;
        run_data_cli(&[
            "import-v2",
            "--addr",
            &addr,
            "--from",
            &self.uri(),
            "--state-path",
            self.dir.path().join("state.json").to_str().unwrap(),
            "--no-proxy",
            "--progress",
            "never",
        ])
        .await
        .unwrap();
        server.abort();
        rows(target.fe_instance(), tables, "23:59").await
    }
}

async fn rows(instance: &Arc<Instance>, tables: &[&str], end: &str) -> Vec<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    for table in tables {
        let query =
            format!("SELECT * FROM {table} WHERE ts < '2026-11-01 {end}:00' ORDER BY ts, host");
        rows.push(values(instance, &query).await);
    }
    rows
}

const NEW_SNAPSHOT: [&str; 7] = [
    "--incremental",
    "--schemas",
    "public",
    "--start-time",
    "2026-11-01T00:00:00Z",
    "--chunk-time-window",
    "1h",
];

#[rstest_reuse::apply(crate::both_deployment_cases)]
async fn test_incremental_export_follows_the_source(distributed: bool) {
    common_telemetry::init_default_ut_logging();
    let source = Source::new(distributed).await;
    for sql in [
        "CREATE TABLE cpu (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         PARTITION ON COLUMNS (host) (host < '01:00', host >= '01:00')",
        "CREATE TABLE logs (host STRING, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         WITH ('append_mode' = 'true')",
        "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE) \
         ENGINE = metric WITH ('physical_metric_table' = '')",
        "CREATE TABLE requests (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         ENGINE = metric WITH ('on_physical_table' = 'phy')",
        "CREATE TABLE errors (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         ENGINE = metric WITH ('on_physical_table' = 'phy')",
        "CREATE VIEW recent AS SELECT * FROM cpu",
    ] {
        source.sql(sql).await;
    }
    let mut tables = vec!["cpu", "logs", "requests", "errors"];
    for table in &tables {
        for time in ["00:10", "01:10", "02:10"] {
            source.write(table, time).await;
        }
    }

    let error = source
        .export("02:30", &["--incremental"])
        .await
        .unwrap_err();
    assert!(
        error.contains("--start-time and --chunk-time-window are required"),
        "{error}"
    );
    assert!(!source.path().join("manifest.json").exists());

    let copies = source.export("02:30", &NEW_SNAPSHOT).await.unwrap();
    assert_eq!(copies, ["public@1", "public@2", "public@3"]);
    source.assert_dirs(&["1", "2", "3"]);
    source.verify().await.unwrap();
    assert_eq!(
        source.import(&tables).await,
        source.rows(&tables, "02:30").await
    );

    // Without new data, a run only publishes its state.
    let chunks = source.manifest()["chunks"].clone();
    assert!(
        source
            .export("02:30", &["--incremental"])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(source.manifest()["chunks"], chunks);
    assert_eq!(source.manifest()["schema_id"], 2);

    // Late writes replace the chunks they fall into, for the written tables only.
    for (table, time) in [
        ("cpu", "00:20"),
        ("requests", "00:20"),
        ("logs", "01:20"),
        ("cpu", "02:40"),
        ("cpu", "03:10"),
    ] {
        source.write(table, time).await;
    }
    let copies = source.export("03:15", &NEW_SNAPSHOT).await.unwrap();
    assert_eq!(
        copies,
        [
            "cpu@4",
            "errors@4",
            "logs@5",
            "public@6",
            "public@7",
            "requests@4"
        ]
    );
    source.assert_dirs(&["4", "5", "6", "7"]);
    source.verify().await.unwrap();
    let published = source.rows(&tables, "03:15").await;
    assert_eq!(source.import(&tables).await, published);

    // An interrupted run leaves the published state alone.
    source
        .sql("CREATE TABLE fresh (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX)")
        .await;
    source.write("fresh", "01:30").await;
    source.write("cpu", "02:20").await;
    *source.copies.fail.lock().unwrap() = Some("cpu@9".to_string());
    let error = source
        .export("04:00", &["--incremental"])
        .await
        .unwrap_err();
    assert!(error.contains("SQL request failed"), "{error}");
    assert_eq!(*source.copies.fail.lock().unwrap(), None);
    source.verify().await.unwrap();
    assert_eq!(source.import(&tables).await, published);
    let error = source
        .export("03:30", &["--incremental"])
        .await
        .unwrap_err();
    assert!(
        error.contains("earlier than the end of the last run"),
        "{error}"
    );

    // The next run finishes it with new ids, also if the tables changed since.
    source.sql("ALTER TABLE cpu ADD COLUMN dc STRING").await;
    source
        .sql("CREATE TABLE late (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX)")
        .await;
    source.write("late", "00:40").await;
    let copies = source.export("04:00", &["--incremental"]).await.unwrap();
    assert_eq!(copies, ["cpu@11", "late@13", "public@12"]);
    source.assert_dirs(&["8", "11", "12", "13"]);
    source.verify().await.unwrap();
    tables.extend(["fresh", "late"]);
    assert_eq!(
        source.import(&tables).await,
        source.rows(&tables, "04:00").await
    );

    let copies = source
        .export("04:00", &[&NEW_SNAPSHOT[..6], &["2h", "--force"]].concat())
        .await
        .unwrap();
    assert_eq!(copies, ["public@1", "public@2"]);
    source.assert_dirs(&["1", "2"]);
    assert_eq!(
        source.import(&tables).await,
        source.rows(&tables, "04:00").await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_incremental_export_finishes_its_first_run() {
    common_telemetry::init_default_ut_logging();
    let source = Source::new(false).await;
    let tables = ["cpu", "logs"];
    for table in tables {
        source
            .sql(&format!(
                "CREATE TABLE {table} (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX)"
            ))
            .await;
    }
    source.write("cpu", "00:10").await;
    source.write("logs", "02:10").await;

    *source.copies.fail.lock().unwrap() = Some("public@2".to_string());
    let args = [
        &NEW_SNAPSHOT[..],
        &["--format", "csv", "--chunk-parallelism", "2"],
    ]
    .concat();
    let error = source.export("03:00", &args).await.unwrap_err();
    assert!(error.contains("SQL request failed"), "{error}");
    assert_eq!(*source.copies.fail.lock().unwrap(), None);
    assert!(source.verify().await.is_err());

    // The flags that the snapshot fixes can be omitted.
    source.write("cpu", "02:20").await;
    let copies = source.export("03:00", &["--incremental"]).await.unwrap();
    assert!(copies.contains(&"public@4".to_string()), "{copies:?}");
    source.verify().await.unwrap();
    let manifest = source.manifest();
    assert_eq!(manifest["format"], "csv");
    assert_eq!(
        source.import(&tables).await,
        source.rows(&tables, "03:00").await
    );

    // A snapshot that was created without the flag cannot be extended.
    let plain = source
        .export("03:00", &["--force", "--schemas", "public"])
        .await
        .unwrap();
    assert_eq!(plain, ["public@1"]);
    let error = source
        .export("03:00", &["--incremental"])
        .await
        .unwrap_err();
    assert!(error.contains("created without it"), "{error}");
}

#[rstest_reuse::apply(crate::both_deployment_cases)]
async fn test_incremental_export_follows_table_changes(distributed: bool) {
    common_telemetry::init_default_ut_logging();
    let source = Source::new(distributed).await;
    source.create(&["cpu", "logs", "old", "gone"]).await;
    for sql in [
        "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE) \
         ENGINE = metric WITH ('physical_metric_table' = '')",
        "CREATE TABLE requests (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         ENGINE = metric WITH ('on_physical_table' = 'phy')",
        "CREATE TABLE errors (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         ENGINE = metric WITH ('on_physical_table' = 'phy')",
    ] {
        source.sql(sql).await;
    }
    for table in ["cpu", "logs", "old", "gone", "requests", "errors"] {
        source.write(table, "00:10").await;
        source.write(table, "01:10").await;
    }
    source
        .sql("INSERT INTO cpu (host, val, note, ts) VALUES ('a', 2, 'old', '2026-11-01 00:20:00')")
        .await;
    // Deduplication hides one of these rows.
    source.write("logs", "00:10").await;
    source.sql("ADMIN FLUSH_TABLE('cpu')").await;
    let copies = source.export("02:00", &NEW_SNAPSHOT).await.unwrap();
    assert_eq!(copies, ["public@1", "public@2"]);

    // Kept data still fits after these changes, except that of a new name or mode.
    let dropped = ["old", "gone", "errors"];
    let dropped_rows = source.rows(&dropped, "02:00").await;
    for sql in [
        "ALTER TABLE old RENAME renamed",
        "DROP TABLE gone",
        "DROP TABLE errors",
        "ALTER TABLE cpu ADD COLUMN dc STRING",
        "ALTER TABLE cpu DROP COLUMN note",
        "ALTER TABLE logs SET 'append_mode' = 'true'",
    ] {
        source.sql(sql).await;
    }
    let copies = source.export("02:00", &["--incremental"]).await.unwrap();
    assert_eq!(copies, ["logs@3", "logs@4", "renamed@3", "renamed@4"]);
    source.verify().await.unwrap();
    let live = ["cpu", "logs", "renamed", "requests"];
    let rows = source.rows(&live, "02:00").await;
    assert_eq!(rows[1].len(), 3);
    assert_eq!(source.import(&live).await, rows);
    assert_eq!(source.import(&dropped).await, dropped_rows);

    // Data that does not fit anymore is exported again or left out.
    for sql in [
        "ALTER TABLE cpu ADD COLUMN note STRING",
        "CREATE VIEW gone AS SELECT * FROM cpu",
        "DROP TABLE logs",
        "CREATE TABLE logs (ts TIMESTAMP TIME INDEX, val DOUBLE) \
         ENGINE = metric WITH ('physical_metric_table' = '')",
    ] {
        source.sql(sql).await;
    }
    let copies = source.export("02:00", &["--incremental"]).await.unwrap();
    assert_eq!(copies, ["cpu@5", "cpu@6"]);
    source.verify().await.unwrap();
    source.assert_dirs(&["5", "6"]);
    let manifest = source.manifest();
    assert_eq!(
        manifest["incremental"]["dropped_columns"],
        serde_json::json!({})
    );
    let mut files: Vec<_> = std::fs::read_dir(source.path().join("data/public/5"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(
        files,
        ["cpu", "errors", "old", "renamed", "requests"].map(|table| format!("{table}.parquet"))
    );
    let live = ["cpu", "gone", "renamed", "requests"];
    assert_eq!(
        source.import(&live).await,
        source.rows(&live, "02:00").await
    );
    assert_eq!(
        source.import(&["old", "errors"]).await,
        [dropped_rows[0].clone(), dropped_rows[2].clone()]
    );

    // Nothing is left to do.
    let copies = source.export("02:00", &["--incremental"]).await.unwrap();
    assert!(copies.is_empty(), "{copies:?}");
}

#[rstest_reuse::apply(crate::both_deployment_cases)]
async fn test_incremental_export_adapts_to_changes_during_a_run(distributed: bool) {
    common_telemetry::init_default_ut_logging();
    let source = Source::new(distributed).await;
    source.create(&["cpu", "logs", "gone"]).await;
    for table in ["cpu", "logs", "gone"] {
        for time in ["00:10", "01:10", "02:10"] {
            source.write(table, time).await;
        }
    }

    // The type changes after two chunks were exported. The first one also holds a
    // table that is dropped again.
    source.change_before(
        "public@1",
        &["CREATE TABLE tmp (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX)"],
    );
    source.change_before(
        "public@3",
        &["DROP TABLE tmp", "ALTER TABLE cpu MODIFY COLUMN val STRING"],
    );
    *source.copies.fail.lock().unwrap() = Some("cpu@5".to_string());
    let error = source.export("02:30", &NEW_SNAPSHOT).await.unwrap_err();
    assert!(error.contains("SQL request failed"), "{error}");
    assert_eq!(*source.copies.fail.lock().unwrap(), None);
    assert!(source.path().join("data/public/1/tmp.parquet").exists());

    // The resumed run carries the other tables over from its own earlier exports.
    // It finds that another column changed since.
    source.sql("ALTER TABLE cpu DROP COLUMN note").await;
    let copies = source.export("02:30", &["--incremental"]).await.unwrap();
    assert_eq!(copies, ["cpu@7", "cpu@8"]);
    source.assert_dirs(&["4", "7", "8"]);
    source.verify().await.unwrap();
    let tables = ["cpu", "logs", "gone"];
    let rows = source.rows(&tables, "02:30").await;
    assert_eq!(source.import(&tables).await, rows);

    // COPY DATABASE skips the dropped table, so its chunk is exported again.
    source.change_before("public@9", &["DROP TABLE gone"]);
    let copies = source.export("03:00", &["--incremental"]).await.unwrap();
    assert_eq!(copies, ["public@10", "public@9"]);
    source.assert_dirs(&["4", "7", "10"]);
    assert_eq!(source.import(&tables).await, rows);

    // The data of cpu cannot be exported again, so the snapshot keeps the old data
    // and the old definition.
    source.sql("ALTER TABLE cpu MODIFY COLUMN val DOUBLE").await;
    source.change_before("cpu@11", &["DROP TABLE cpu"]);
    source
        .export("03:00", &["--incremental"])
        .await
        .unwrap_err();
    let copies = source.export("03:00", &["--incremental"]).await.unwrap();
    assert!(copies.is_empty(), "{copies:?}");
    source.verify().await.unwrap();
    assert_eq!(source.import(&tables).await, rows);
}
