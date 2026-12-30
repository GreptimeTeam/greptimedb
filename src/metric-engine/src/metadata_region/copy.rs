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

//! Streams logical column metadata into the target region during repartition.

use std::collections::HashMap;

use common_base::readable_size::ReadableSize;
use common_telemetry::info;
use futures_util::{Stream, TryStreamExt, future, pin_mut, stream};
use store_api::storage::RegionId;

use crate::error::Result;
use crate::metadata_region::MetadataRegion;
use crate::utils;

// The row limit bounds per-row protobuf overhead. The byte limit counts key/value payload.
const COPY_BATCH_ROWS: usize = 8 * 1024;
const COPY_BATCH_BYTES: ReadableSize = ReadableSize::mb(4);
// Every write waits for the WAL, so the batches of a group are written in parallel. A group is
// also what a copy holds in memory at a time.
const COPY_PARALLELISM: usize = 8;

type Batch = Vec<(String, String)>;

impl MetadataRegion {
    /// Updates logical region metadata so that any entries previously referencing
    /// `source_region_id` are modified to reference the data region of `physical_region_id`.
    ///
    /// This method should be called after copying files from `source_region_id`
    /// into the target region. It scans the metadata for the target physical
    /// region, finds logical regions with the same region number as the source,
    /// and reinserts region and column entries updated to use the target's
    /// region number.
    pub async fn transform_logical_region_metadata(
        &self,
        physical_region_id: RegionId,
        source_region_id: RegionId,
    ) -> Result<()> {
        let limit = self.mito.mito_config().default_region_write_buffer_size;
        self.copy_logical_regions(
            physical_region_id,
            source_region_id,
            copy_parallelism(limit),
            |target, batches| self.put_batches(target, batches),
        )
        .await
    }

    async fn copy_logical_regions<Fut: Future<Output = Result<()>>>(
        &self,
        physical_region_id: RegionId,
        source_region_id: RegionId,
        parallelism: usize,
        mut put: impl FnMut(RegionId, Vec<Batch>) -> Fut,
    ) -> Result<()> {
        let metadata_region_id = utils::to_metadata_region_id(physical_region_id);
        let data_region_id = utils::to_data_region_id(physical_region_id);
        let target_by_source = self
            .logical_regions(data_region_id)
            .await?
            .into_iter()
            .filter(|r| r.region_number() == source_region_id.region_number())
            .map(|id| {
                (
                    id.as_u64().to_string(),
                    RegionId::new(id.table_id(), data_region_id.region_number()),
                )
            })
            .collect::<HashMap<_, _>>();
        if target_by_source.is_empty() {
            info!(
                "No logical regions found from source region {}, physical region id: {}",
                source_region_id, physical_region_id,
            );
            return Ok(());
        }

        // The copied SSTs may contain entries for other regions or columns without a
        // live region marker. Only copy columns belonging to the selected markers.
        let mut decoded_name = Vec::new();
        let columns =
            self.scan_entries(metadata_region_id)
                .await?
                .try_filter_map(|(key, value)| {
                    future::ready(
                        remap_column_key(&key, &target_by_source, &mut decoded_name)
                            .map(|key| key.map(|key| (key, value))),
                    )
                });
        let mut put_batches = |batches| put(metadata_region_id, batches);
        copy_entries(columns, parallelism, &mut put_batches).await?;

        // All columns are durable before the first marker is published. If a later
        // marker put fails, retrying replays the completed batches at the same keys.
        let markers = target_by_source
            .values()
            .map(|id| Ok((Self::concat_region_key(*id), String::new())));
        copy_entries(stream::iter(markers), parallelism, put_batches).await?;
        info!(
            "Transformed {} logical regions metadata to physical region {}, source region: {}",
            target_by_source.len(),
            data_region_id,
            source_region_id
        );
        Ok(())
    }
}

/// Returns how many batches a copy writes at a time under `limit`, the engine's
/// `default_region_write_buffer_size`.
///
/// The engine rejects the writes of a region once its memtables and its writes in flight reach
/// twice the limit, so a group of full batches stays within an eighth of it.
fn copy_parallelism(limit: ReadableSize) -> usize {
    if limit.as_bytes() == 0 {
        return COPY_PARALLELISM;
    }
    let batches = limit.as_bytes() / (8 * COPY_BATCH_BYTES.as_bytes());
    (batches as usize).clamp(1, COPY_PARALLELISM)
}

/// Copies entries into WAL-backed puts in groups of `parallelism` batches, waiting for each group
/// before reading further. An entry larger than the payload budget gets a batch of its own.
async fn copy_entries<Fut: Future<Output = Result<()>>>(
    entries: impl Stream<Item = Result<(String, String)>>,
    parallelism: usize,
    mut put_batches: impl FnMut(Vec<Batch>) -> Fut,
) -> Result<()> {
    pin_mut!(entries);
    let mut batches = Vec::new();
    let mut batch = Vec::new();
    let mut bytes = 0;
    while let Some((key, value)) = entries.try_next().await? {
        let size = key.len() + value.len();
        if !batch.is_empty()
            && (batch.len() == COPY_BATCH_ROWS
                || bytes + size > COPY_BATCH_BYTES.as_bytes() as usize)
        {
            batches.push(std::mem::take(&mut batch));
            bytes = 0;
            if batches.len() == parallelism {
                put_batches(std::mem::take(&mut batches)).await?;
            }
        }
        bytes += size;
        batch.push((key, value));
    }
    if !batch.is_empty() {
        batches.push(batch);
    }
    if !batches.is_empty() {
        put_batches(batches).await?;
    }
    Ok(())
}

/// Retains the encoded column name and validates it with one reusable scratch buffer.
fn remap_column_key(
    key: &str,
    target_by_source: &HashMap<String, RegionId>,
    decoded_name: &mut Vec<u8>,
) -> Result<Option<String>> {
    let Some((source, encoded)) = MetadataRegion::split_column_key(key) else {
        return Ok(None);
    };
    let Some(&target) = target_by_source.get(source) else {
        return Ok(None);
    };
    *decoded_name =
        MetadataRegion::decode_column_name(source, encoded, std::mem::take(decoded_name))?
            .into_bytes();
    Ok(Some(MetadataRegion::encoded_column_key(target, encoded)))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mito2::config::MitoConfig;
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::RegionRequest;

    use super::*;
    use crate::config::EngineConfig;
    use crate::test_util::TestEnv;
    use crate::utils::to_metadata_region_id;

    async fn batch_lengths(entries: impl Iterator<Item = (String, String)>) -> Vec<usize> {
        let mut lengths = Vec::new();
        copy_entries(stream::iter(entries.map(Ok)), 1, |batches| {
            lengths.extend(batches.iter().map(Vec::len));
            future::ready(Ok(()))
        })
        .await
        .unwrap();
        lengths
    }

    #[tokio::test]
    async fn test_copy_entries_row_limit() {
        let entries = || (0..).map(|id| (id.to_string(), String::new()));
        assert_eq!(
            batch_lengths(entries().take(COPY_BATCH_ROWS)).await,
            [COPY_BATCH_ROWS]
        );
        assert_eq!(
            batch_lengths(entries().take(COPY_BATCH_ROWS + 1)).await,
            [COPY_BATCH_ROWS, 1]
        );
    }

    #[tokio::test]
    async fn test_copy_entries_payload_limit() {
        let entries = || {
            [
                (
                    "key".to_string(),
                    "a".repeat(COPY_BATCH_BYTES.as_bytes() as usize - 5),
                ),
                ("b".to_string(), "c".to_string()),
                ("d".to_string(), String::new()),
            ]
            .into_iter()
        };
        assert_eq!(batch_lengths(entries().take(2)).await, [2]);
        assert_eq!(batch_lengths(entries()).await, [2, 1]);
    }

    #[tokio::test]
    async fn test_transform_retries_partial_marker_publication() {
        let env = TestEnv::new().await;
        let target = env.default_physical_region_id();
        env.create_physical_region(target, "/copy", vec![]).await;
        let region = to_metadata_region_id(target);
        let source = RegionId::new(target.table_id(), 0);
        let metadata = env.metadata_region();
        let tables = 1..=COPY_BATCH_ROWS as u32 + 1;
        let source_id = |table| RegionId::new(table, source.region_number());
        let target_id = |table| RegionId::new(table, target.region_number());
        let mut input = tables
            .clone()
            .map(|id| {
                (
                    MetadataRegion::concat_region_key(source_id(id)),
                    String::new(),
                )
            })
            .collect::<Vec<_>>();
        input.push((
            MetadataRegion::concat_column_key(source_id(1), "col"),
            "value".into(),
        ));
        metadata.put_entries(region, input).await.unwrap();

        let mut puts = Vec::new();
        let err = metadata
            .copy_logical_regions(target, source, 1, |region, batches| {
                puts.extend(batches.iter().map(Vec::len));
                let fail = puts.len() == 3;
                let metadata = &metadata;
                async move {
                    if fail {
                        return crate::error::InvalidRequestSnafu {
                            region_id: region,
                            reason: "injected marker put error",
                        }
                        .fail();
                    }
                    metadata.put_batches(region, batches).await
                }
            })
            .await
            .unwrap_err();
        assert!(matches!(err, crate::error::Error::InvalidRequest { .. }));
        assert_eq!(puts, [1, COPY_BATCH_ROWS, 1]);
        assert_eq!(
            metadata
                .get(
                    region,
                    &MetadataRegion::concat_column_key(target_id(1), "col")
                )
                .await
                .unwrap()
                .as_deref(),
            Some("value")
        );
        let target_markers = async || {
            metadata
                .logical_regions(target)
                .await
                .unwrap()
                .into_iter()
                .filter(|id| id.region_number() == target.region_number())
                .collect::<std::collections::BTreeSet<_>>()
        };
        let expected = tables.map(target_id).collect();
        let partial = target_markers().await;
        assert_eq!(partial.len(), COPY_BATCH_ROWS);
        assert!(partial.is_subset(&expected));

        metadata
            .transform_logical_region_metadata(target, source)
            .await
            .unwrap();
        assert_eq!(target_markers().await, expected);
    }

    #[tokio::test]
    async fn test_copy_entries_retries_after_partial_write() {
        let env = TestEnv::new().await;
        let region = env.default_physical_region_id();
        env.create_physical_region(region, "/copy", vec![]).await;
        let metadata = env.metadata_region();
        let region = to_metadata_region_id(region);

        // The oversized first entry is flushed alone. The second is still buffered
        // when the input fails, so a retry must be able to replay the first entry.
        let entries = [
            (
                "large".to_string(),
                "x".repeat(COPY_BATCH_BYTES.as_bytes() as usize + 1),
            ),
            ("tail".to_string(), "value".to_string()),
        ];
        let failure = crate::error::InvalidRequestSnafu {
            region_id: region,
            reason: "injected read error",
        }
        .build();
        let input = entries.iter().cloned().map(Ok).chain([Err(failure)]);
        assert!(
            copy_entries(stream::iter(input), 1, |batches| metadata
                .put_batches(region, batches))
            .await
            .is_err()
        );
        assert_eq!(
            metadata.get(region, "large").await.unwrap(),
            Some(entries[0].1.clone())
        );
        assert_eq!(metadata.get(region, "tail").await.unwrap(), None);

        copy_entries(stream::iter(entries.into_iter().map(Ok)), 1, |batches| {
            metadata.put_batches(region, batches)
        })
        .await
        .unwrap();
        assert_eq!(
            metadata.get(region, "tail").await.unwrap().as_deref(),
            Some("value")
        );
    }

    #[tokio::test]
    async fn test_invalid_source_column_leaves_target_marker_unpublished() {
        let env = TestEnv::new().await;
        let target = env.default_physical_region_id();
        env.create_physical_region(target, "/copy", vec![]).await;
        let metadata = env.metadata_region();
        let region = to_metadata_region_id(target);
        let source = RegionId::new(target.table_id(), 0);
        let logical = RegionId::new(10, source.region_number());
        let target_logical = RegionId::new(logical.table_id(), target.region_number());

        // /w decodes to 0xff, which is not a UTF-8 column name.
        metadata
            .put_entries(
                region,
                vec![
                    (MetadataRegion::concat_region_key(logical), String::new()),
                    (
                        MetadataRegion::encoded_column_key(logical, "/w"),
                        "value".to_string(),
                    ),
                ],
            )
            .await
            .unwrap();

        let err = metadata
            .transform_logical_region_metadata(target, source)
            .await
            .unwrap_err();
        assert_eq!(
            metadata
                .get(region, &MetadataRegion::concat_region_key(target_logical))
                .await
                .unwrap(),
            None
        );
        assert!(
            matches!(err, crate::error::Error::InvalidRequest { region_id, .. } if region_id == logical),
            "{err}"
        );
    }

    #[test]
    fn test_copy_parallelism_follows_region_write_buffer_limit() {
        for (limit_mb, parallelism) in [
            (0, 8),
            (6, 1),
            (32, 1),
            (64, 2),
            (128, 4),
            (255, 7),
            (256, 8),
            (1024, 8),
        ] {
            assert_eq!(
                copy_parallelism(ReadableSize::mb(limit_mb)),
                parallelism,
                "{limit_mb} MiB"
            );
        }
    }

    #[tokio::test]
    async fn test_transform_under_region_write_buffer_limit() {
        // Eight of the batches below are more than twice this limit.
        let mito_config = MitoConfig {
            default_region_write_buffer_size: ReadableSize::mb(6),
            ..Default::default()
        };
        let env = TestEnv::with_mito_config("", mito_config, EngineConfig::default()).await;
        let target = env.default_physical_region_id();
        env.create_physical_region(target, "/copy", vec![]).await;
        let metadata = env.metadata_region();
        let region = to_metadata_region_id(target);
        let source = RegionId::new(target.table_id(), 0);
        let logical = RegionId::new(10, source.region_number());
        let marker = (MetadataRegion::concat_region_key(logical), String::new());
        metadata.put_entries(region, vec![marker]).await.unwrap();
        // Each column fills a batch of its own.
        let value = "v".repeat(COPY_BATCH_BYTES.as_bytes() as usize / 2);
        for i in 0..2 * COPY_PARALLELISM {
            let key = MetadataRegion::concat_column_key(logical, &format!("column_{i}"));
            let column = (key, value.clone());
            metadata.put_entries(region, vec![column]).await.unwrap();
        }
        metadata
            .mito
            .handle_request(region, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();

        metadata
            .transform_logical_region_metadata(target, source)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_transform_marked_source_regions_across_batches() {
        let env = TestEnv::new().await;
        let target = env.default_physical_region_id();
        env.create_physical_region(target, "/copy", vec![]).await;
        let metadata = env.metadata_region();
        let region = to_metadata_region_id(target);
        let source = RegionId::new(target.table_id(), 0);
        let id = |table| RegionId::new(table, source.region_number());
        let target_id = |table| RegionId::new(table, target.region_number());
        let marker = MetadataRegion::concat_region_key;
        let column = MetadataRegion::concat_column_key;
        let mut entries = vec![
            (marker(id(10)), String::new()),
            (column(id(10), "标签"), "old-format value".to_string()),
            (marker(id(11)), String::new()),
            (column(id(12), "orphan"), "value".to_string()),
            (marker(RegionId::new(13, 3)), String::new()),
        ];
        let mut expected = BTreeMap::from([
            (marker(target_id(10)), String::new()),
            (
                column(target_id(10), "标签"),
                "old-format value".to_string(),
            ),
            (marker(target_id(11)), String::new()),
        ]);
        // The source SST has two full column batches and one trailing column.
        for i in 0..2 * COPY_BATCH_ROWS {
            let name = format!("column_{i}");
            entries.push((column(id(10), &name), i.to_string()));
            expected.insert(column(target_id(10), &name), i.to_string());
        }
        expected.extend(entries.iter().cloned());
        metadata.put_entries(region, entries).await.unwrap();
        metadata
            .mito
            .handle_request(region, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();

        // Columns and markers never share a group, whatever the parallelism.
        for (parallelism, expected_groups) in [
            (
                1,
                vec![
                    vec![COPY_BATCH_ROWS],
                    vec![COPY_BATCH_ROWS],
                    vec![1],
                    vec![2],
                ],
            ),
            (
                2,
                vec![vec![COPY_BATCH_ROWS, COPY_BATCH_ROWS], vec![1], vec![2]],
            ),
            (16, vec![vec![COPY_BATCH_ROWS, COPY_BATCH_ROWS, 1], vec![2]]),
        ] {
            let mut groups = Vec::new();
            metadata
                .copy_logical_regions(target, source, parallelism, |region, batches| {
                    groups.push(batches.iter().map(Vec::len).collect::<Vec<_>>());
                    metadata.put_batches(region, batches)
                })
                .await
                .unwrap();
            assert_eq!(groups, expected_groups);
            let actual = metadata.load_all(region).await.unwrap();
            assert_eq!(actual.key_values.len(), expected.len());
            for (key, value) in &expected {
                assert_eq!(
                    actual.key_values.get(key),
                    Some(value),
                    "metadata key {key}"
                );
            }
        }
    }
}
