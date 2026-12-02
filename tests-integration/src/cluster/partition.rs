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

use common_test_util::recordbatch::check_output_stream;
use frontend::instance::Instance;

use crate::test_util::execute_sql;

/// Returns the partition metadata query used by cluster integration tests.
pub fn query_partitions_sql(table_name: &str) -> String {
    // We query information_schema.partitions to assert repartition results across engines,
    // rather than relying on SHOW CREATE TABLE formatting differences.
    format!(
        "\
SELECT table_catalog, table_schema, table_name, partition_name, partition_expression, \
partition_description, greptime_partition_id, partition_ordinal_position \
FROM information_schema.partitions \
WHERE table_name = '{}' \
ORDER BY partition_ordinal_position;",
        table_name
    )
}

/// Creates a Mito table with three partitions on `id`.
pub async fn create_on_columns_test_table(instance: &Arc<Instance>, table_name: &str) {
    let sql = format!(
        r#"
        CREATE TABLE `{table_name}`(
          `id` INT,
          `city` STRING,
          `ts` TIMESTAMP TIME INDEX,
          PRIMARY KEY(`id`, `city`)
        ) PARTITION ON COLUMNS (`id`) (
          `id` < 10,
          `id` >= 10 AND `id` < 20,
          `id` >= 20
        ) ENGINE = mito;
        "#
    );
    execute_sql(instance, &sql).await;
}

/// Runs a synchronous partition ALTER and verifies both existing rows and subsequent writes.
pub async fn check_partition_column_change(
    instance: &Arc<Instance>,
    table_name: &str,
    alter_sql: &str,
) {
    create_on_columns_test_table(instance, table_name).await;
    insert_on_columns_old_rows(instance, table_name).await;
    execute_sql(instance, alter_sql).await;

    let result = execute_sql(
        instance,
        &format!("SELECT * FROM `{table_name}` ORDER BY `id`, `city`"),
    )
    .await;
    let expected = "\
+----+----------+---------------------+
| id | city     | ts                  |
+----+----------+---------------------+
| 1  | London   | 2022-01-01T00:00:00 |
| 5  | New York | 2022-01-01T00:00:00 |
| 10 | Paris    | 2022-01-01T00:00:00 |
| 15 | Tokyo    | 2022-01-01T00:00:00 |
| 20 | Beijing  | 2022-01-01T00:00:00 |
+----+----------+---------------------+";
    check_output_stream(result.data, expected).await;

    let sql = format!(
        r#"
        INSERT INTO `{table_name}` VALUES
          (2, 'Amsterdam', '2022-01-02 00:00:00'),
          (7, 'Zurich', '2022-01-02 00:00:00'),
          (12, 'Berlin', '2022-01-02 00:00:00');
        "#
    );
    execute_sql(instance, &sql).await;

    assert_partition_column_rows(instance, table_name).await;
}

/// Checks every pre- and post-repartition row, including rows on the split boundary.
pub async fn assert_partition_column_rows(instance: &Arc<Instance>, table_name: &str) {
    assert_partition_expression(instance, table_name, "id, city").await;
    let result = execute_sql(
        instance,
        &format!("SELECT * FROM `{table_name}` ORDER BY `id`, `city`"),
    )
    .await;
    let expected = "\
+----+-----------+---------------------+
| id | city      | ts                  |
+----+-----------+---------------------+
| 1  | London    | 2022-01-01T00:00:00 |
| 2  | Amsterdam | 2022-01-02T00:00:00 |
| 5  | New York  | 2022-01-01T00:00:00 |
| 7  | Zurich    | 2022-01-02T00:00:00 |
| 10 | Paris     | 2022-01-01T00:00:00 |
| 12 | Berlin    | 2022-01-02T00:00:00 |
| 15 | Tokyo     | 2022-01-01T00:00:00 |
| 20 | Beijing   | 2022-01-01T00:00:00 |
+----+-----------+---------------------+";
    check_output_stream(result.data, expected).await;
}

/// Builds a REPARTITION statement that splits the lowest ID range by city.
pub fn repartition_on_columns_sql(table_name: &str) -> String {
    format!(
        r#"
        ALTER TABLE `{table_name}` REPARTITION (
          `id` < 10
        ) ON COLUMNS (`id`, `city`) INTO (
          `id` < 10 AND `city` < 'M',
          `id` < 10 AND `city` >= 'M'
        );
        "#
    )
}

/// Builds a SPLIT PARTITION statement that splits the lowest ID range by city.
pub fn split_on_columns_sql(table_name: &str) -> String {
    format!(
        r#"
        ALTER TABLE `{table_name}` SPLIT PARTITION (
          `id` < 10
        ) ON COLUMNS (`id`, `city`) INTO (
          `id` < 10 AND `city` < 'M',
          `id` < 10 AND `city` >= 'M'
        );
        "#
    )
}

/// Checks the partition expression reported for every partition of the table.
pub async fn assert_partition_expression(
    instance: &Arc<Instance>,
    table_name: &str,
    expected_partition_expression: &str,
) {
    let result = execute_sql(
        instance,
        &format!(
            "SELECT DISTINCT partition_expression FROM information_schema.partitions WHERE table_name = '{table_name}' ORDER BY partition_expression"
        ),
    )
    .await;
    let expected = format!(
        "\
+----------------------+
| partition_expression |
+----------------------+
| {expected_partition_expression:<20} |
+----------------------+"
    );
    check_output_stream(result.data, &expected).await;
}

async fn insert_on_columns_old_rows(instance: &Arc<Instance>, table_name: &str) {
    let sql = format!(
        r#"
        INSERT INTO `{table_name}` VALUES
          (1, 'London', '2022-01-01 00:00:00'),
          (5, 'New York', '2022-01-01 00:00:00'),
          (10, 'Paris', '2022-01-01 00:00:00'),
          (15, 'Tokyo', '2022-01-01 00:00:00'),
          (20, 'Beijing', '2022-01-01 00:00:00');
        "#
    );
    execute_sql(instance, &sql).await;
}
