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

mod buckets;
pub mod compactor;
mod json2;
mod last_non_null;
pub mod memory_manager;
mod overlap;
pub mod picker;
pub(crate) mod progress;
mod reader;
#[cfg(test)]
pub(crate) use reader::CompactionSstReaderBuilder;
pub mod run;
mod scheduler;
mod task;
#[cfg(test)]
mod test_util;
mod twcs;
mod unit;
mod window;

use std::any::Any;
use std::collections::HashMap;

use common_meta::key::SchemaMetadataManagerRef;
use common_telemetry::{debug, error};
use common_time::TimeToLive;
use common_time::range::TimestampRange;
pub(crate) use json2::{
    Json2RewritePlans, collect_json2_rewrite_plans, rewrite_json2_batch, rewrite_json2_schema,
};
pub(crate) use scheduler::{
    CancelCompactionResult, CompactionCoordinator, CompactionExecution, CompactionPickFinished,
    CompactionScheduler, CompactionState, CompactionStateRef, CompactionTransition,
};
pub use scheduler::{CompactionGuard, CompactionRequest};
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use store_api::mito_engine_options::{TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM, TWCS_TRIGGER_FILE_NUM};
use store_api::storage::RegionId;

use crate::error::{GetSchemaMetadataSnafu, Result, TimeoutSnafu};
use crate::sst::file::{FileHandle, FileMeta, Level};

/// Drops an inherited window value that cannot be represented as whole seconds.
///
/// Regions opened before the one-second minimum was enforced may still inherit
/// such a value. Removing only that key keeps the remaining trigger options.
fn sanitize_unrepresentable_window(map: &mut HashMap<String, String>) {
    let key = store_api::mito_engine_options::TWCS_TIME_WINDOW;
    let unrepresentable = map.get(key).is_some_and(|value| {
        humantime::parse_duration(value)
            .map(|window| window < std::time::Duration::from_secs(1))
            .unwrap_or(true)
    });
    if unrepresentable && map.remove(key).is_some() {
        debug!(
            "Ignoring an inherited compaction window below one second; the window is inferred again"
        );
    }
}

/// Finds compaction options and TTL together with a single metadata fetch to reduce RTT.
pub(crate) async fn find_dynamic_options(
    region_id: RegionId,
    region_options: &crate::region::options::RegionOptions,
    schema_metadata_manager: &SchemaMetadataManagerRef,
) -> Result<(crate::region::options::CompactionOptions, TimeToLive)> {
    let table_id = region_id.table_id();
    if let (true, Some(ttl)) = (region_options.compaction_override, region_options.ttl) {
        debug!(
            "Use region options directly for table {}: compaction={:?}, ttl={:?}",
            table_id, region_options.compaction, region_options.ttl
        );
        return Ok((region_options.compaction.clone(), ttl));
    }

    let db_options = tokio::time::timeout(
        crate::config::FETCH_OPTION_TIMEOUT,
        schema_metadata_manager.get_schema_options_by_table_id(table_id),
    )
    .await
    .context(TimeoutSnafu)?
    .context(GetSchemaMetadataSnafu)?;

    let ttl = if let Some(ttl) = region_options.ttl {
        debug!(
            "Use region TTL directly for table {}: ttl={:?}",
            table_id, region_options.ttl
        );
        ttl
    } else {
        db_options
            .as_ref()
            .and_then(|options| options.ttl)
            .unwrap_or_default()
            .into()
    };

    let compaction = if !region_options.compaction_override {
        if let Some(schema_opts) = db_options {
            let mut map: HashMap<String, String> = schema_opts
                .extra_options
                .iter()
                .filter_map(|(k, v)| {
                    if k.starts_with("compaction.") {
                        Some((k.clone(), v.clone()))
                    } else {
                        None
                    }
                })
                .collect();
            // Historical metadata may contain both aliases; prefer the canonical key.
            if map.contains_key(TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM) {
                map.remove(TWCS_TRIGGER_FILE_NUM);
            }
            // A window this release cannot represent must not discard the
            // other inherited options; drop only the unusable value.
            sanitize_unrepresentable_window(&mut map);
            if map.is_empty() {
                region_options.compaction.clone()
            } else {
                crate::region::options::RegionOptions::try_from_options(region_id, &map)
                    .map(|o| o.compaction)
                    .unwrap_or_else(|e| {
                        error!(e; "Failed to create RegionOptions from map");
                        region_options.compaction.clone()
                    })
            }
        } else {
            debug!(
                "DB options is None for table {}, use region compaction: compaction={:?}",
                table_id, region_options.compaction
            );
            region_options.compaction.clone()
        }
    } else {
        debug!(
            "No schema options for table {}, use region compaction: compaction={:?}",
            table_id, region_options.compaction
        );
        region_options.compaction.clone()
    };

    debug!(
        "Resolved dynamic options for table {}: compaction={:?}, ttl={:?}",
        table_id, compaction, ttl
    );
    Ok((compaction, ttl))
}

#[derive(Debug, Clone)]
pub struct CompactionOutput {
    /// Compaction output file level.
    pub output_level: Level,
    /// Compaction input files.
    pub inputs: Vec<FileHandle>,
    /// Whether to remove deletion markers.
    pub filter_deleted: bool,
    /// Compaction output time range. Only windowed compaction specifies output time range.
    pub output_time_range: Option<TimestampRange>,
}

/// SerializedCompactionOutput is a serialized version of [CompactionOutput] by replacing [FileHandle] with [FileMeta].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerializedCompactionOutput {
    output_level: Level,
    inputs: Vec<FileMeta>,
    filter_deleted: bool,
    output_time_range: Option<TimestampRange>,
}

/// Returns the printable reason carried by a caught panic payload.
pub(crate) fn format_panic_reason(payload: &(dyn Any + Send + 'static)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        message.to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// A rewrite is balanced when the peers contribute at least the largest input size.
pub(crate) fn bytes_balanced(largest: u128, total: u128) -> bool {
    largest <= total - largest
}

#[cfg(test)]
mod progress_option_tests {
    use std::collections::HashMap;

    use super::sanitize_unrepresentable_window;

    #[test]
    fn test_unrepresentable_inherited_window_keeps_siblings() {
        let mut map = HashMap::from([
            (
                "compaction.twcs.time_window".to_string(),
                "500ms".to_string(),
            ),
            (
                "compaction.twcs.active_window.l1_merge_trigger".to_string(),
                "32".to_string(),
            ),
        ]);
        sanitize_unrepresentable_window(&mut map);
        // Only the unusable window is dropped, so the trigger survives.
        assert!(!map.contains_key("compaction.twcs.time_window"));
        assert_eq!(
            Some(&"32".to_string()),
            map.get("compaction.twcs.active_window.l1_merge_trigger")
        );

        let mut valid =
            HashMap::from([("compaction.twcs.time_window".to_string(), "2h".to_string())]);
        sanitize_unrepresentable_window(&mut valid);
        assert_eq!(
            Some(&"2h".to_string()),
            valid.get("compaction.twcs.time_window")
        );

        let mut empty = HashMap::from([("compaction.twcs.time_window".to_string(), String::new())]);
        sanitize_unrepresentable_window(&mut empty);
        assert!(empty.is_empty());
    }
}
