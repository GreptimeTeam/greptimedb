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

//! Inputs for a node's persisted sketch implementation.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::hash::Hasher;
use std::sync::Arc;

use async_trait::async_trait;
use common_error::ext::BoxedError;
use common_time::range::TimestampRange;
use partition::expr::PartitionExpr;
use store_api::index_snapshot::{RegionIndexSnapshot, SnapshotFile};
use store_api::sketch::{SketchRequest, SketchResponse, SketchSamplingInfo, SketchSamplingOptions};
use store_api::storage::FileId;
use twox_hash::XxHash64;

/// One selection for all columns and operations in this call. Missing indexes are not replaced.
/// Read index generations through `snapshot` using the canonical references from `files`.
pub struct SketchReadContext<'a> {
    pub snapshot: &'a dyn RegionIndexSnapshot,
    pub files: Box<dyn Iterator<Item = Result<SnapshotFile, BoxedError>> + Send + 'a>,
    /// Sample identity. The handler supplies the per-file row diagnostics after reading coverage.
    pub sampling: Option<SketchSamplingInfo>,
    /// Request-wide budget for sketch directory and algorithm payload bytes, not network
    /// transfer (Puffin footers are excluded). The handler must charge cache hits too.
    pub max_read_bytes: u64,
}

impl<'a> SketchReadContext<'a> {
    pub(crate) fn new(
        snapshot: &'a dyn RegionIndexSnapshot,
        range: TimestampRange,
        sampling: Option<SketchSamplingOptions>,
        max_read_bytes: u64,
    ) -> Result<Self, BoxedError> {
        let scope = snapshot.metadata().partition_expr.as_deref();
        let region_expr = scope
            .map(PartitionExpr::from_json_str)
            .transpose()
            .map_err(BoxedError::new)?
            .flatten();
        let mut previous = None;
        let files = snapshot.files(range, None).filter_map(move |file| {
            file.and_then(|file| {
                let eligible = overlaps_region(
                    scope,
                    region_expr.as_ref(),
                    file.partition_expr.as_deref(),
                    &mut previous,
                )?;
                Ok(eligible.then_some(file))
            })
            .transpose()
        });
        if let Some(opts) = sampling {
            let (files, sampling) = sample_files(files, opts)?;
            Ok(Self {
                snapshot,
                files: Box::new(files.into_values().map(Ok)),
                sampling: Some(sampling),
                max_read_bytes,
            })
        } else {
            Ok(Self {
                snapshot,
                files: Box::new(files),
                sampling: None,
                max_read_bytes,
            })
        }
    }
}

// Unknown scopes stay visible for the handler to report coverage gaps. Shared SSTs may have
// different serialized bounds even when their ranges overlap the current partition.
fn overlaps_region(
    region_scope: Option<&str>,
    region: Option<&PartitionExpr>,
    file_scope: Option<&str>,
    previous: &mut Option<(String, bool)>,
) -> Result<bool, BoxedError> {
    let (Some(region), Some(scope)) = (region, file_scope) else {
        return Ok(true);
    };
    if region_scope == Some(scope) {
        return Ok(true);
    }
    if let Some((last, overlaps)) = previous
        && last == scope
    {
        return Ok(*overlaps);
    }
    let overlaps = match PartitionExpr::from_json_str(scope).map_err(BoxedError::new)? {
        Some(file) if file != *region => partition::overlap::associate_from_to(
            std::slice::from_ref(&file),
            std::slice::from_ref(region),
        )
        .map_err(BoxedError::new)?
        .iter()
        .any(|targets| !targets.is_empty()),
        _ => true,
    };
    *previous = Some((scope.to_owned(), overlaps));
    Ok(overlaps)
}

type Sample = BTreeMap<(u64, FileId), SnapshotFile>;

// Keep the lowest seeded priorities, including unindexed files. Memory scales with the
// number actually selected, not the caller's limit or the number of files in the region.
fn sample_files(
    files: impl Iterator<Item = Result<SnapshotFile, BoxedError>>,
    opts: SketchSamplingOptions,
) -> Result<(Sample, SketchSamplingInfo), BoxedError> {
    let mut selected = Sample::new();
    let mut candidate_files = 0;
    for file in files {
        let file = file?;
        candidate_files += 1;
        let id = file.file.file_id;
        let key = (XxHash64::oneshot(opts.seed, id.as_bytes()), id);
        if selected.len() == opts.max_files as usize {
            if selected
                .last_key_value()
                .is_none_or(|(last, _)| key >= *last)
            {
                continue;
            }
            selected.pop_last();
        }
        selected.insert(key, file);
    }
    // Commutative aggregation identifies the set, even if another seed selects it in a different order.
    let fingerprint = selected.values().fold(0u64, |fingerprint, file| {
        let mut hash = XxHash64::with_seed(0);
        hash.write(&file.file.region_id.as_u64().to_le_bytes());
        hash.write(file.file.file_id.as_bytes());
        if let Some(version) = file.file.index_version {
            hash.write(&version.to_le_bytes());
        }
        fingerprint.wrapping_add(hash.finish())
    });
    let info = SketchSamplingInfo {
        candidate_files,
        sampled_files: selected.len() as u64,
        fingerprint,
        rows_squared_sum: 0.0,
        max_file_rows: 0,
    };
    Ok((selected, info))
}

/// Node-scoped semantic reader. It uses the engine's file selection without opening another
/// snapshot, resampling per operation, or replacing files that lack an index.
#[async_trait]
pub trait SketchReadHandler: Send + Sync + Debug {
    /// Node-side ceiling, including requests with no explicit limit.
    fn max_read_bytes(&self) -> u64;

    /// Reads coverage directories but does not decode algorithm payloads.
    async fn stat(
        &self,
        context: SketchReadContext<'_>,
        request: &SketchRequest,
    ) -> Result<SketchResponse, BoxedError>;

    /// Merges complete buckets across the selected files, preserving per-operation coverage gaps.
    async fn query(
        &self,
        context: SketchReadContext<'_>,
        request: &SketchRequest,
    ) -> Result<SketchResponse, BoxedError>;
}

/// Registration type for [`common_base::Plugins`].
pub type SketchReadHandlerRef = Arc<dyn SketchReadHandler>;

#[cfg(test)]
mod tests {
    use common_time::Timestamp;
    use datatypes::value::Value;
    use partition::expr::col;
    use store_api::storage::{FileRef, RegionId};

    use super::*;

    fn file(id: u8, version: Option<u64>) -> SnapshotFile {
        SnapshotFile {
            file: FileRef::new(RegionId::new(1, 2), FileId::from_bytes([id; 16]), version),
            level: 1,
            time_range: (Timestamp::new_second(0), Timestamp::new_second(1)),
            file_size: 1,
            num_rows: 1,
            partition_expr: None,
        }
    }

    #[test]
    fn test_file_sample_ignores_order_and_keeps_missing_indexes() {
        let opts = SketchSamplingOptions {
            max_files: 3,
            seed: 17,
        };
        let (sample, info) = sample_files((0..10).map(|id| Ok(file(id, None))), opts).unwrap();
        let (reversed, same) =
            sample_files((0..10).rev().map(|id| Ok(file(id, None))), opts).unwrap();
        assert_eq!(info, same);
        assert_eq!((info.candidate_files, info.sampled_files), (10, 3));
        assert!(sample.keys().eq(reversed.keys()));
        // Rebuilding every index changes the reported generations but never the file membership.
        let (rebuilt, info2) = sample_files((0..10).map(|id| Ok(file(id, Some(0)))), opts).unwrap();
        assert!(sample.keys().eq(rebuilt.keys()));
        assert_ne!(info.fingerprint, info2.fingerprint);
    }

    #[test]
    fn test_excludes_only_provably_disjoint_files() {
        let region = col("key").lt(Value::Int64(10));
        let outside = col("key").gt_eq(Value::Int64(10)).as_json_str().unwrap();
        let inside = col("key").eq(Value::Int64(7)).as_json_str().unwrap();
        let mut previous = None;
        for (scope, eligible) in [
            (Some(outside.as_str()), false),
            (Some(outside.as_str()), false),
            (Some(inside.as_str()), true),
            (None, true),
        ] {
            assert_eq!(
                overlaps_region(None, Some(&region), scope, &mut previous).unwrap(),
                eligible
            );
        }
    }
}
