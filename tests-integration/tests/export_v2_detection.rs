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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use cli::DatabaseClient;
use cli::export_v2::detect::{Detection, DirtyReason, detect};
use cli::export_v2::manifest::{ChunkMeta, TimeRange};
use cli::export_v2::plan::plan_run;
use common_datasource::object_store::LocalFileAccess;
use common_test_util::find_workspace_path;
use frontend::instance::Instance;
use tests_integration::cluster::GreptimeDbClusterBuilder;
use tests_integration::standalone::GreptimeDbStandaloneBuilder;
use tests_integration::test_util::execute_sql;

fn at(hour: u32, minute: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 1, hour, minute, 0).unwrap()
}

async fn serve(instance: Arc<Instance>) -> DatabaseClient {
    let server = servers::http::HttpServerBuilder::new(servers::http::HttpOptions::default())
        .with_sql_handler(instance)
        .build();
    let app = server.build(server.make_app()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    DatabaseClient::new(
        addr,
        "greptime".to_string(),
        None,
        Duration::from_secs(60),
        None,
        true,
    )
}

/// Writes one row at the given time and returns after it is flushed.
async fn write(instance: &Arc<Instance>, table: &str, key: &str, time: DateTime<Utc>) {
    insert(instance, table, key, time).await;
    // The rows of a logical table are in the regions of its physical table.
    let flushed = if table == "requests" { "phy" } else { table };
    execute_sql(instance, &format!("ADMIN FLUSH_TABLE('{flushed}')")).await;
}

async fn insert(instance: &Arc<Instance>, table: &str, key: &str, time: DateTime<Utc>) {
    let ts = time.timestamp_millis();
    execute_sql(
        instance,
        &format!("INSERT INTO {table} (host, val, ts) VALUES ('{key}', 1, {ts})"),
    )
    .await;
}

/// Table, reason and bounds of a dirty range.
type DirtyRow<'a> = (
    &'a str,
    DirtyReason,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
);

fn dirty(detection: &Detection) -> BTreeSet<DirtyRow<'_>> {
    detection
        .dirty
        .iter()
        .flat_map(|region| {
            assert_eq!(region.schema, "public");
            region
                .ranges
                .iter()
                .map(|range| (region.table.as_str(), region.reason, range.min, range.max))
        })
        .collect()
}

async fn file_ids(client: &DatabaseClient) -> BTreeSet<String> {
    client
        .sql_in_public("SELECT file_id FROM information_schema.ssts_manifest")
        .await
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|row| row[0].as_str().unwrap().to_string())
        .collect()
}

#[rstest_reuse::apply(crate::both_deployment_cases)]
async fn test_export_v2_detects_changed_data(distributed: bool) {
    common_telemetry::init_default_ut_logging();
    let name = "export_v2_detection";
    let (cluster, standalone);
    let instance = if distributed {
        cluster = GreptimeDbClusterBuilder::new(name)
            .await
            .with_datanodes(2)
            .with_local_file_access(LocalFileAccess::sandboxed(find_workspace_path(".")).unwrap())
            .build(false)
            .await;
        cluster.fe_instance()
    } else {
        standalone = GreptimeDbStandaloneBuilder::new(name).build().await;
        standalone.fe_instance()
    };
    let client = serve(instance.clone()).await;
    let schemas = ["public".to_string()];

    for sql in [
        "CREATE TABLE cpu (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')",
        "CREATE TABLE logs (host STRING, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         WITH ('append_mode' = 'true')",
        "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE) \
         ENGINE = metric WITH ('physical_metric_table' = '')",
        "CREATE TABLE requests (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         ENGINE = metric WITH ('on_physical_table' = 'phy')",
        &format!(
            "CREATE EXTERNAL TABLE ext WITH (location = '{}', format = 'csv')",
            find_workspace_path("/tests/data/csv/various_type.csv")
                .display()
                .to_string()
                .replace('\\', "/")
        ),
        "CREATE VIEW recent AS SELECT * FROM cpu",
    ] {
        execute_sql(instance, sql).await;
    }
    insert(instance, "cpu", "a", at(0, 10)).await;
    write(instance, "cpu", "z", at(1, 10)).await;
    write(instance, "logs", "x", at(1, 20)).await;
    insert(instance, "requests", "a", at(0, 5)).await;
    write(instance, "requests", "z", at(2, 10)).await;

    // Without state, every file is dirty. Logical and external tables and views
    // have no regions to check.
    let first = detect(&client, &schemas, &BTreeMap::new()).await.unwrap();
    let written = DirtyReason::Written;
    assert_eq!(
        dirty(&first),
        BTreeSet::from([
            ("cpu", written, Some(at(0, 10)), Some(at(0, 10))),
            ("cpu", written, Some(at(1, 10)), Some(at(1, 10))),
            ("logs", written, Some(at(1, 20)), Some(at(1, 20))),
            ("phy", written, Some(at(0, 5)), Some(at(2, 10))),
        ])
    );
    let recorded = first
        .regions
        .values()
        .map(|state| {
            assert!(state.flushed_sequence > 0, "{state:?}");
            assert_eq!(state.known_files, BTreeSet::new());
            (state.table.as_deref(), state.append_mode)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        recorded,
        [
            (Some("cpu"), false),
            (Some("cpu"), false),
            (Some("logs"), true),
            (None, false),
        ]
    );

    let unchanged = detect(&client, &schemas, &first.regions).await.unwrap();
    assert_eq!(unchanged.dirty, []);
    assert_eq!(unchanged.regions, first.regions);

    // Late rows are found once they are flushed.
    insert(instance, "cpu", "a", at(0, 30)).await;
    insert(instance, "requests", "a", at(1, 30)).await;
    let buffered = detect(&client, &schemas, &first.regions).await.unwrap();
    assert_eq!(buffered.dirty, []);
    for table in ["cpu", "phy"] {
        execute_sql(instance, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
    }
    let late = detect(&client, &schemas, &buffered.regions).await.unwrap();
    assert_eq!(
        dirty(&late),
        BTreeSet::from([
            ("cpu", written, Some(at(0, 30)), Some(at(0, 30))),
            ("phy", written, Some(at(1, 30)), Some(at(1, 30))),
        ])
    );

    let published = (0..3)
        .map(|hour| {
            let range = TimeRange::new(Some(at(hour, 0)), Some(at(hour + 1, 0)));
            let mut chunk = ChunkMeta::new(hour + 1, range);
            chunk.mark_completed(vec![], None);
            chunk
        })
        .collect::<Vec<_>>();
    let plan = plan_run(
        &TimeRange::new(Some(at(0, 0)), Some(at(4, 0))),
        Duration::from_secs(3600),
        &published,
        4,
        &late.dirty,
    );
    let tables = |table: &str| {
        Some(BTreeMap::from([(
            "public".to_string(),
            BTreeSet::from([table.to_string()]),
        )]))
    };
    assert_eq!(
        plan.chunks
            .into_iter()
            .map(|chunk| (chunk.id, chunk.replaces, chunk.tables))
            .collect::<Vec<_>>(),
        [
            (4, vec![1], tables("cpu")),
            (5, vec![2], tables("phy")),
            (6, vec![], None),
        ]
    );

    // Compaction rewrites files whose rows are all exported.
    let files = file_ids(&client).await;
    execute_sql(instance, "ADMIN COMPACT_TABLE('cpu', 'swcs', '86400')").await;
    assert_ne!(file_ids(&client).await, files);
    let compacted = detect(&client, &schemas, &late.regions).await.unwrap();
    assert_eq!(compacted.dirty, []);
    assert_eq!(compacted.regions, late.regions);

    // The files do not change, but what they are exported as does.
    execute_sql(instance, "ALTER TABLE logs RENAME events").await;
    execute_sql(instance, "ALTER TABLE cpu SET 'append_mode' = 'true'").await;
    let altered = detect(&client, &schemas, &compacted.regions).await.unwrap();
    let append_mode = DirtyReason::AppendModeChanged;
    assert_eq!(
        dirty(&altered),
        BTreeSet::from([
            ("cpu", append_mode, Some(at(0, 10)), Some(at(0, 30))),
            ("cpu", append_mode, Some(at(1, 10)), Some(at(1, 10))),
            (
                "events",
                DirtyReason::Renamed,
                Some(at(1, 20)),
                Some(at(1, 20))
            ),
        ])
    );
    let unchanged = detect(&client, &schemas, &altered.regions).await.unwrap();
    assert_eq!(unchanged.dirty, []);

    // A region without files keeps its state, and later files are above it.
    execute_sql(instance, "TRUNCATE TABLE events").await;
    let truncated = detect(&client, &schemas, &altered.regions).await.unwrap();
    assert_eq!(truncated.dirty, []);
    assert_eq!(truncated.regions, altered.regions);
    write(instance, "events", "y", at(0, 40)).await;
    let rewritten = detect(&client, &schemas, &truncated.regions).await.unwrap();
    assert_eq!(
        dirty(&rewritten),
        BTreeSet::from([("events", written, Some(at(0, 40)), Some(at(0, 40)))])
    );
}
