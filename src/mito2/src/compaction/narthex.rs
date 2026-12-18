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

//! Check label coverage before scheduling local or remote sample compaction.

use std::collections::{HashMap, HashSet};

use common_telemetry::warn;
use futures::TryStreamExt;

use crate::cache::CacheStrategy;
use crate::compaction::compactor::CompactionRegion;
use crate::compaction::picker::PickerOutput;
use crate::compaction::unit::CompactionUnit;
use crate::error::Result;
use crate::series_index::columnar::reader::ColumnarReader;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::FormatType;
use crate::sst::file::{FileHandle, RegionFileId, overlaps};

/// Keep every slice sharing an input together. Dropping just one slice could
/// still remove its input when another slice publishes. TTL removals are separate.
pub(super) async fn retain_covered(
    region: &CompactionRegion,
    plan: &mut PickerOutput,
) -> Result<()> {
    if region.region_options.sst_format != Some(FormatType::Narthex) || plan.outputs.is_empty() {
        return Ok(());
    }
    let Some(units) = CompactionUnit::from_picker(plan.clone()) else {
        // Leave inconsistent plans to the scheduler's existing validation.
        return Ok(());
    };
    let mut checked = HashMap::new();
    let mut skipped = HashSet::new();
    for unit in units {
        if unit.outputs.is_empty() {
            continue;
        }
        for file in &unit.inputs {
            if !has_coverage(region, file, &mut checked).await? {
                warn!(
                    "Skipping sample compaction without series index coverage for region {}, sample {:?}",
                    region.region_id,
                    file.file_id()
                );
                skipped.extend(unit.inputs.iter().map(FileHandle::file_id));
                break;
            }
        }
    }
    plan.outputs.retain(|output| {
        !output
            .inputs
            .iter()
            .any(|file| skipped.contains(&file.file_id()))
    });
    Ok(())
}

async fn has_coverage(
    region: &CompactionRegion,
    file: &FileHandle,
    checked: &mut HashMap<RegionFileId, bool>,
) -> Result<bool> {
    let indexes = region.current_version.ssts.series_indexes();
    let range = file.time_range();
    if !indexes
        .values()
        .any(|index| overlaps(&index.time_range(), &range))
    {
        return Ok(false);
    }
    let layer = &region.access_layer;
    let samples = SamplesReader::open_cached(
        layer.object_store().clone(),
        file.clone(),
        &layer.build_region_dir(file.region_id()),
        CacheStrategy::Compaction(region.cache_manager.clone()).columnar_metadata(),
    )
    .await?;
    // Only legacy samples have embedded labels that a rewrite could discard.
    // Modern sample compaction never reads series objects.
    if samples.id_layout() {
        return Ok(true);
    }
    for index in indexes.values() {
        if !overlaps(&index.time_range(), &range) {
            continue;
        }
        let readable = match checked.entry(index.file_id()) {
            std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let result = check_index(region, index).await;
                if let Err(error) = &result {
                    warn!(?error, index = ?index.file_id(), "Cannot verify legacy sample labels");
                }
                *entry.insert(result.is_ok())
            }
        };
        if !readable {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn check_index(region: &CompactionRegion, index: &FileHandle) -> Result<()> {
    let layer = &region.access_layer;
    let mut reader = ColumnarReader::open_cached(
        layer.object_store().clone(),
        index.clone(),
        &layer.build_region_dir(index.region_id()),
        None,
    )
    .await?;
    reader.adapt_tags(&region.region_metadata)?;
    // The catalog alone cannot prove that the label blocks are readable.
    let mut keys = reader.read_full_keys(index.time_range());
    while keys.try_next().await?.is_some() {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use store_api::storage::FileId;

    use super::*;
    use crate::compaction::CompactionOutput;
    use crate::compaction::compactor::new_test_compaction_region;
    use crate::compaction::test_util::new_file_handle;

    #[tokio::test]
    async fn uncovered_samples_are_not_replaced_or_expired() {
        let mut region = new_test_compaction_region().await;
        region.region_options.sst_format = Some(FormatType::Narthex);
        let sample = new_file_handle(FileId::random(), 100, 200, 0);
        let expired = new_file_handle(FileId::random(), 0, 10, 0);
        let output = CompactionOutput {
            output_level: 1,
            inputs: vec![sample],
            filter_deleted: true,
            output_time_range: None,
        };
        let mut plan = PickerOutput {
            outputs: vec![output.clone(), output],
            expired_ssts: vec![expired.clone()],
            ..Default::default()
        };
        retain_covered(&region, &mut plan).await.unwrap();
        assert!(plan.outputs.is_empty());
        assert_eq!(plan.expired_ssts.len(), 1);
        assert_eq!(plan.expired_ssts[0].file_id(), expired.file_id());
    }
}
