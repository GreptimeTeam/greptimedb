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

pub mod cluster_info;
pub mod config;
pub mod crd;
/// CSV dump writer utilities for fuzz tests.
pub mod csv_dump_writer;
pub mod health;
pub mod kafka_wal_http;
pub mod migration;
pub mod network_chaos;
pub mod partition;
pub mod pod_failure;
pub mod procedure;
#[cfg(feature = "unstable")]
pub mod process;
pub mod retry;
/// SQL dump writer utilities for fuzz tests.
pub mod sql_dump_writer;
pub mod wait;

use std::env;
use std::str::FromStr;

use common_base::readable_size::ReadableSize;
use common_telemetry::info;
use common_telemetry::tracing::log::LevelFilter;
use paste::paste;
use snafu::ResultExt;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{ConnectOptions, MySql, Pool};

use crate::error::{self, Result};
use crate::ir::Ident;

/// Database connections
pub struct Connections {
    pub mysql: Option<Pool<MySql>>,
}

const GT_MYSQL_ADDR: &str = "GT_MYSQL_ADDR";

/// Connects to GreptimeDB via env variables.
pub async fn init_greptime_connections_via_env() -> Connections {
    crate::install_rustls_crypto_provider();

    let _ = dotenv::dotenv();
    let mysql = if let Ok(addr) = env::var(GT_MYSQL_ADDR) {
        Some(addr)
    } else {
        info!("GT_MYSQL_ADDR is empty, ignores test");
        None
    };

    init_greptime_connections(mysql).await
}

/// Connects to GreptimeDB.
pub async fn init_greptime_connections(mysql: Option<String>) -> Connections {
    let mysql = if let Some(addr) = mysql {
        let opts = format!("mysql://{addr}/public")
            .parse::<MySqlConnectOptions>()
            .unwrap()
            .log_statements(LevelFilter::Off);

        Some(MySqlPoolOptions::new().connect_with(opts).await.unwrap())
    } else {
        None
    };

    Connections { mysql }
}

const GT_FUZZ_BINARY_PATH: &str = "GT_FUZZ_BINARY_PATH";
const GT_FUZZ_INSTANCE_ROOT_DIR: &str = "GT_FUZZ_INSTANCE_ROOT_DIR";

/// The variables for unstable test
pub struct UnstableTestVariables {
    pub binary_path: String,
    pub root_dir: Option<String>,
}

/// Loads env variables for unstable test
pub fn load_unstable_test_env_variables() -> UnstableTestVariables {
    let _ = dotenv::dotenv();
    let binary_path = env::var(GT_FUZZ_BINARY_PATH).expect("GT_FUZZ_BINARY_PATH not found");
    let root_dir = env::var(GT_FUZZ_INSTANCE_ROOT_DIR).ok();

    UnstableTestVariables {
        binary_path,
        root_dir,
    }
}

pub const GT_FUZZ_CLUSTER_NAMESPACE: &str = "GT_FUZZ_CLUSTER_NAMESPACE";
pub const GT_FUZZ_CLUSTER_NAME: &str = "GT_FUZZ_CLUSTER_NAME";

/// Flushes memtable to SST file.
pub async fn flush_memtable(e: &Pool<MySql>, table_name: &Ident) -> Result<()> {
    let sql = format!("admin flush_table(\"{}\")", table_name);
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(e)
        .await
        .context(error::ExecuteQuerySnafu { sql })?;
    info!("Flush table: {}\n\nResult: {result:?}\n\n", table_name);

    Ok(())
}

/// Triggers a compaction for table
pub async fn compact_table(e: &Pool<MySql>, table_name: &Ident) -> Result<()> {
    let sql = format!("admin compact_table(\"{}\")", table_name);
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(e)
        .await
        .context(error::ExecuteQuerySnafu { sql })?;
    info!("Compact table: {}\n\nResult: {result:?}\n\n", table_name);

    Ok(())
}

/// Compacts `table_name` with the strict-window mode, which rewrites even a lone file.
///
/// A merge is refused while a participant still holds an SST another region created, and a split
/// hands the parent's files to its children unchanged; this is what materialises them again.
pub async fn compact_table_strict_window(e: &Pool<MySql>, table_name: &Ident) -> Result<()> {
    let sql = format!(
        "admin compact_table(\"{}\", \"strict_window\", \"window=3600\")",
        table_name
    );
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(e)
        .await
        .context(error::ExecuteQuerySnafu { sql })?;
    info!(
        "Strict-window compact table: {}\n\nResult: {result:?}\n\n",
        table_name
    );

    Ok(())
}

/// Compacts one region with the strict-window mode, which rewrites even a lone file.
///
/// The narrow counterpart of [`compact_table_strict_window`]: it settles the regions a merge
/// refusal names without rewriting every partition of the table.
pub async fn compact_region_strict_window(e: &Pool<MySql>, region_id: u64) -> Result<()> {
    let sql = format!("admin compact_region({region_id}, \"strict_window\", \"window=3600\")");
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(e)
        .await
        .context(error::ExecuteQuerySnafu { sql })?;
    info!("Strict-window compact region: {region_id}\n\nResult: {result:?}\n\n");

    Ok(())
}

/// The regions a merge refusal named, and how many it elided.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RefusedRegions {
    /// Distinct regions the message named, in message order.
    pub regions: Vec<u64>,
    /// Offenders the message elided behind `; and N more`.
    pub more: usize,
}

impl RefusedRegions {
    /// Whether the message elided offenders, leaving `regions` incomplete.
    pub fn is_truncated(&self) -> bool {
        self.more > 0
    }
}

/// Parses the `region <id> holds file <id>` entries out of a merge refusal message.
pub fn parse_refused_regions(message: &str) -> RefusedRegions {
    let mut regions: Vec<u64> = Vec::new();
    for entry in message.split("region ").skip(1) {
        let Some(region_id) = refused_region_id(entry) else {
            continue;
        };
        if !regions.contains(&region_id) {
            regions.push(region_id);
        }
    }

    RefusedRegions {
        regions,
        more: elided_offenders(message),
    }
}

/// Reads the region id of one `region <id> holds file` entry, or `None` if it is not one.
fn refused_region_id(entry: &str) -> Option<u64> {
    let digits_len = entry.bytes().take_while(u8::is_ascii_digit).count();
    let region_id = entry[..digits_len].parse::<u64>().ok()?;
    // A `RegionId` renders as `4398046511104(1024, 1)`; the numeric id precedes the suffix.
    let tail = &entry[digits_len..];
    let tail = match tail.strip_prefix('(') {
        Some(suffix) => &suffix[suffix.find(')')? + 1..],
        None => tail,
    };

    tail.starts_with(" holds file").then_some(region_id)
}

/// Reads `N` out of the `; and N more` a refusal appends when it elides offenders.
fn elided_offenders(message: &str) -> usize {
    let Some(start) = message.rfind("and ") else {
        return 0;
    };
    let tail = &message[start + "and ".len()..];
    let digits_len = tail.bytes().take_while(u8::is_ascii_digit).count();
    if digits_len == 0 || !tail[digits_len..].starts_with(" more") {
        return 0;
    }

    tail[..digits_len].parse().unwrap_or(0)
}

pub const GT_FUZZ_INPUT_MAX_ROWS: &str = "GT_FUZZ_INPUT_MAX_ROWS";
pub const GT_FUZZ_INPUT_MAX_TABLES: &str = "GT_FUZZ_INPUT_MAX_TABLES";
pub const GT_FUZZ_INPUT_MAX_COLUMNS: &str = "GT_FUZZ_INPUT_MAX_COLUMNS";
pub const GT_FUZZ_INPUT_MAX_ALTER_ACTIONS: &str = "GT_FUZZ_INPUT_MAX_ALTER_ACTIONS";
pub const GT_FUZZ_INPUT_MAX_INSERT_ACTIONS: &str = "GT_FUZZ_INPUT_MAX_INSERT_ACTIONS";
pub const FUZZ_OVERRIDE_PREFIX: &str = "GT_FUZZ_OVERRIDE_";
/// Enables CSV dump generation for fuzz runs.
pub const GT_FUZZ_DUMP_TABLE_CSV: &str = "GT_FUZZ_DUMP_TABLE_CSV";
/// Base directory for CSV dump sessions.
pub const GT_FUZZ_DUMP_DIR: &str = "GT_FUZZ_DUMP_DIR";
/// Directory suffix used by one CSV dump session.
pub const GT_FUZZ_DUMP_SUFFIX: &str = "GT_FUZZ_DUMP_SUFFIX";
/// Max in-memory CSV buffer size before auto flush.
pub const GT_FUZZ_DUMP_BUFFER_MAX_BYTES: &str = "GT_FUZZ_DUMP_BUFFER_MAX_BYTES";

/// Reads an override value for a fuzz parameter from env `GT_FUZZ_OVERRIDE_<NAME>`.
pub fn get_fuzz_override<T>(name: &str) -> Option<T>
where
    T: std::str::FromStr,
{
    let _ = dotenv::dotenv();
    let key = format!("{}{}", FUZZ_OVERRIDE_PREFIX, name.to_ascii_uppercase());
    env::var(&key).ok().and_then(|v| v.parse().ok())
}

/// Returns CSV dump base directory.
pub fn get_gt_fuzz_dump_dir() -> String {
    let _ = dotenv::dotenv();
    env::var(GT_FUZZ_DUMP_DIR).unwrap_or_else(|_| "/tmp/greptime-fuzz-dumps".to_string())
}

/// Returns CSV dump directory suffix.
pub fn get_gt_fuzz_dump_suffix() -> String {
    let _ = dotenv::dotenv();
    env::var(GT_FUZZ_DUMP_SUFFIX).unwrap_or_else(|_| ".repartition-metric-csv".to_string())
}

/// Returns max CSV in-memory buffer size.
pub fn get_gt_fuzz_dump_buffer_max_bytes() -> usize {
    let _ = dotenv::dotenv();
    env::var(GT_FUZZ_DUMP_BUFFER_MAX_BYTES)
        .ok()
        .and_then(|value| {
            value.parse::<usize>().ok().or_else(|| {
                ReadableSize::from_str(&value)
                    .ok()
                    .map(|size| size.as_bytes() as usize)
            })
        })
        .unwrap_or(8 * 1024 * 1024)
}

macro_rules! make_get_from_env_helper {
    ($key:expr, $default: expr) => {
        paste! {
            #[doc = "Retrieves `" $key "` environment variable \
                     or returns a default value (`" $default "`) if the environment variable is not set.
            "]
            pub fn [<get_ $key:lower>]() -> usize {
                get_from_env_or_default_value($key, $default)
            }
        }
    };
}

make_get_from_env_helper!(GT_FUZZ_INPUT_MAX_ALTER_ACTIONS, 256);
make_get_from_env_helper!(GT_FUZZ_INPUT_MAX_INSERT_ACTIONS, 4);
make_get_from_env_helper!(GT_FUZZ_INPUT_MAX_ROWS, 512);
make_get_from_env_helper!(GT_FUZZ_INPUT_MAX_TABLES, 32);
make_get_from_env_helper!(GT_FUZZ_INPUT_MAX_COLUMNS, 16);

/// Retrieves a value from the environment variables
/// or returns a default value if the environment variable is not set.
fn get_from_env_or_default_value(key: &str, default_value: usize) -> usize {
    let _ = dotenv::dotenv();
    if let Ok(value) = env::var(key) {
        value.parse().unwrap()
    } else {
        default_value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_refused_regions() {
        let message = "Cannot remap regions that hold files they did not create: region \
                       4398046511104(1024, 1) holds file 018f3b1e-0000-7000-8000-0000000000aa that \
                       another region created; region 4398046511105(1024, 2) holds file \
                       018f3b1e-0000-7000-8000-0000000000bb that another region created; region \
                       4398046511104(1024, 1) holds file \
                       018f3b1e-0000-7000-8000-0000000000cc that another region created";

        assert_eq!(
            RefusedRegions {
                regions: vec![4398046511104, 4398046511105],
                more: 0,
            },
            parse_refused_regions(message)
        );
        assert!(!parse_refused_regions(message).is_truncated());
    }

    #[test]
    fn test_parse_refused_regions_truncated() {
        let message = "Cannot remap regions that hold files they did not create: region \
                       4398046511104 holds file 018f3b1e-0000-7000-8000-0000000000aa that another \
                       region created; and 3 more";

        let refused = parse_refused_regions(message);
        assert_eq!(vec![4398046511104], refused.regions);
        assert_eq!(3, refused.more);
        assert!(refused.is_truncated());
    }

    #[test]
    fn test_parse_refused_regions_ignores_other_errors() {
        assert_eq!(
            RefusedRegions::default(),
            parse_refused_regions("region 4398046511104 is not ready")
        );
        assert_eq!(
            RefusedRegions::default(),
            parse_refused_regions("no such region")
        );
    }
}
