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

use common_base::readable_size::ReadableSize;
use datafusion_expr::{col, lit};
use store_api::storage::{RegionId, ScanRequest};

use super::scan_slice_test::{
    create_region_in_domain, legacy_scan, put_two_shards, scan_row_sequences, shard, shard_cursor,
    shard_scan,
};
use crate::config::MitoConfig;
use crate::test_util;
use crate::test_util::TestEnv;

/// Restricts the scan to the rows of the series `1`, which is what makes its range result
/// cacheable at all.
fn tag_filtered(request: &mut ScanRequest) {
    request.filters = vec![col("tag_0").eq(lit("1"))];
}

/// A range-cache entry produced by a legacy read must not answer a physical-sequence read: the
/// merged batch set carries no record of which shard produced a row, so replaying it would hand
/// the caller rows the read has already consumed. The two scans below state the same filter and
/// the same exact range over the same file, so only the missing opt-in keeps them apart.
#[tokio::test]
async fn test_shard_scan_does_not_replay_a_legacy_cached_range() {
    let mut env = TestEnv::with_prefix("test_shard_scan_not_replay_legacy_cache").await;
    let engine = env
        .create_engine(MitoConfig {
            range_result_cache_size: ReadableSize::mb(64),
            ..Default::default()
        })
        .await;
    let region = RegionId::new(1, 1);

    // The shards the reads below name are slices of `[0, 5)`, which is what the region routes.
    let schema = create_region_in_domain(&engine, region, &shard("0", "5")).await;
    put_two_shards(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    // Warms the range cache with the legacy read of the rows above the floor 1.
    let mut warm = legacy_scan(1, 20);
    tag_filtered(&mut warm);
    let rows = scan_row_sequences(&engine, region, warm).await;
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4), (4000, 5)],
        rows,
        "the legacy read delivers every row above its floor"
    );

    // The same filter and range, decided per shard: the rows 2 and 3 were consumed by the shard
    // the remaining rows belong to, so the cached legacy answer must not be replayed.
    let mut exact = shard_scan(region, vec![shard_cursor(region, "0", "5", 3)], 1, 20);
    tag_filtered(&mut exact);
    let rows = scan_row_sequences(&engine, region, exact).await;
    assert_eq!(
        vec![(3000, 4), (4000, 5)],
        rows,
        "a physical-sequence read must not be answered by a range-cache entry of another intent"
    );
}

/// The other direction: a physical-sequence read keeps no range-cache entry, so the legacy read
/// that follows it still sees every row above its own floor instead of the exact read's answer.
#[tokio::test]
async fn test_shard_scan_does_not_fill_the_range_cache() {
    let mut env = TestEnv::with_prefix("test_shard_scan_does_not_fill_cache").await;
    let engine = env
        .create_engine(MitoConfig {
            range_result_cache_size: ReadableSize::mb(64),
            ..Default::default()
        })
        .await;
    let region = RegionId::new(1, 1);

    // The shards the reads below name are slices of `[0, 5)`, which is what the region routes.
    let schema = create_region_in_domain(&engine, region, &shard("0", "5")).await;
    put_two_shards(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let mut exact = shard_scan(region, vec![shard_cursor(region, "0", "5", 3)], 1, 20);
    tag_filtered(&mut exact);
    let rows = scan_row_sequences(&engine, region, exact).await;
    assert_eq!(vec![(3000, 4), (4000, 5)], rows);

    let mut legacy = legacy_scan(1, 20);
    tag_filtered(&mut legacy);
    let rows = scan_row_sequences(&engine, region, legacy).await;
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4), (4000, 5)],
        rows,
        "the legacy read must not inherit the rows a physical-sequence read delivered"
    );
}
