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

use tests_integration::standalone::GreptimeDbStandaloneBuilder;
use tests_integration::test_util::{execute_sql, execute_sql_and_expect};

#[tokio::test(flavor = "multi_thread")]
async fn test_ssts_manifest_time_range_covers_delete_tombstones() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("ssts_manifest_delete_tombstones")
        .build()
        .await;
    let instance = standalone.fe_instance();

    execute_sql(
        instance,
        "CREATE TABLE tombstone_ts (k STRING PRIMARY KEY, v INT, ts TIMESTAMP TIME INDEX) \
         WITH ('compaction.type' = 'twcs', 'compaction.twcs.trigger_file_num' = '100')",
    )
    .await;

    execute_sql(
        instance,
        "INSERT INTO tombstone_ts VALUES ('a', 1, 2000), ('a', 2, 5000), ('a', 3, 20000)",
    )
    .await;
    execute_sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Mixed memtable: puts at 10s, 11s + earlier delete tombstone at 2s.
    execute_sql(
        instance,
        "INSERT INTO tombstone_ts VALUES ('a', 4, 10000), ('a', 5, 11000)",
    )
    .await;
    execute_sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 2000",
    )
    .await;
    execute_sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Mixed memtable: put at 12s + later delete tombstone at 20s.
    execute_sql(instance, "INSERT INTO tombstone_ts VALUES ('a', 6, 12000)").await;
    execute_sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 20000",
    )
    .await;
    execute_sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Tombstone-only memtable deleting a row from the seed SST.
    execute_sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 5000",
    )
    .await;
    execute_sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    execute_sql_and_expect(
        instance,
        "SELECT min_ts, max_ts FROM information_schema.ssts_manifest \
         WHERE table_id = ( \
             SELECT table_id FROM information_schema.tables \
             WHERE table_schema = 'public' AND table_name = 'tombstone_ts' \
         ) \
         ORDER BY sequence ASC",
        "\
+---------------------+---------------------+
| min_ts              | max_ts              |
+---------------------+---------------------+
| 1970-01-01T00:00:02 | 1970-01-01T00:00:20 |
| 1970-01-01T00:00:02 | 1970-01-01T00:00:11 |
| 1970-01-01T00:00:12 | 1970-01-01T00:00:20 |
| 1970-01-01T00:00:05 | 1970-01-01T00:00:05 |
+---------------------+---------------------+",
    )
    .await;

    execute_sql_and_expect(
        instance,
        "SELECT k, v, ts FROM tombstone_ts ORDER BY ts",
        "\
+---+---+---------------------+
| k | v | ts                  |
+---+---+---------------------+
| a | 4 | 1970-01-01T00:00:10 |
| a | 5 | 1970-01-01T00:00:11 |
| a | 6 | 1970-01-01T00:00:12 |
+---+---+---------------------+",
    )
    .await;
}
