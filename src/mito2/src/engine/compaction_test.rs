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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use api::region::RegionResponse;
use api::v1::{ColumnSchema, Rows};
use async_trait::async_trait;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_recordbatch::{RecordBatches, SendableRecordBatchStream};
use common_time::Timestamp;
use datatypes::arrow::array::AsArray;
use datatypes::arrow::datatypes::TimestampMillisecondType;
use parquet::basic::{Encoding, Type as PhysicalType};
use store_api::region_engine::{
    PrepareRequest, RegionEngine, RegionRole, RegionScanner, TimeRangeRows,
};
use store_api::region_request::AlterKind::SetRegionOptions;
use store_api::region_request::{
    EnterStagingRequest, PathType, RegionAlterRequest, RegionCloseRequest, RegionCompactRequest,
    RegionDeleteRequest, RegionFlushRequest, RegionOpenRequest, RegionRequest,
    RegionTruncateRequest, SetRegionOption, StagingPartitionDirective,
};
use store_api::storage::{RegionId, ScanRequest, TimeSeriesRowSelector};
use tokio::sync::{Notify, Semaphore};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::listener::{CompactionListener, EventListener};
use crate::read::scan_region::Scanner;
use crate::region::MitoRegionRef;
use crate::sst::file::{FileHandle, RegionFileId};
use crate::test_util::batch_util::sort_batches_and_print;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows_for_key, column_metadata_to_column_schema, put_rows,
    rows_schema,
};
use crate::time_provider::mock::MockTimeProvider;

pub(crate) async fn put_and_flush(
    engine: &MitoEngine,
    region_id: RegionId,
    column_schemas: &[ColumnSchema],
    rows: Range<usize>,
) {
    let rows = Rows {
        schema: column_schemas.to_vec(),
        rows: build_rows_for_key("a", rows.start, rows.end, 0),
    };
    put_rows(engine, region_id, rows).await;

    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(0, result.affected_rows);
}

async fn flush(engine: &MitoEngine, region_id: RegionId) {
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(0, result.affected_rows);
}

pub(crate) async fn compact(engine: &MitoEngine, region_id: RegionId) {
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_rows, 0);
}

pub(crate) async fn delete_and_flush(
    engine: &MitoEngine,
    region_id: RegionId,
    column_schemas: &[ColumnSchema],
    rows: Range<usize>,
) {
    let row_cnt = rows.len();
    let rows = Rows {
        schema: column_schemas.to_vec(),
        rows: build_rows_for_key("a", rows.start, rows.end, 0),
    };

    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Delete(RegionDeleteRequest {
                rows,
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(row_cnt, result.affected_rows);

    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(0, result.affected_rows);
}

async fn collect_stream_ts(stream: SendableRecordBatchStream) -> Vec<i64> {
    let mut res = Vec::new();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    for batch in batches {
        let ts_col = batch
            .column_by_name("ts")
            .unwrap()
            .as_primitive::<TimestampMillisecondType>();
        res.extend((0..ts_col.len()).map(|i| ts_col.value(i)));
    }
    res
}

#[rstest::rstest]
#[case::split("1B", true)]
#[case::unlimited("0B", false)]
#[tokio::test]
async fn test_strict_window_output_file_size(
    #[values(false, true)] flat_format: bool,
    #[case] max_output_file_size: &str,
    #[case] expect_split: bool,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.max_output_file_size", max_output_file_size)
        .insert_option("max_row_group_row_count", "50")
        .build();
    let columns = crate::test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Each input SST spans both windows. Each series is large enough to exceed
    // the tiny threshold, and must remain intact within its output window.
    for key in ["a", "b", "c"] {
        let rows = [0, 3600]
            .into_iter()
            .flat_map(|start| build_rows_for_key(key, start, start + 1000, start))
            .collect();
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: columns.clone(),
                rows,
            },
        )
        .await;
        flush(&engine, region_id).await;
    }
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let before = RecordBatches::try_collect(stream).await.unwrap();

    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: api::v1::region::compact_request::Options::StrictWindow(
                    api::v1::region::StrictWindow {
                        window_seconds: 3600,
                    },
                ),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    let version = engine.get_region(region_id).unwrap().version();
    assert!(version.ssts.levels()[0].files.is_empty());
    let primary_key_mapper = version.ssts.primary_key_mapper();
    let files = version.ssts.levels()[1].files().collect::<Vec<_>>();
    let max_output_size = files.iter().map(|file| file.size()).max().unwrap();
    assert_eq!(
        6000,
        files
            .iter()
            .map(|file| file.meta_ref().num_rows)
            .sum::<u64>()
    );
    for start in [0, 3600] {
        let window_files = files
            .iter()
            .filter(|file| {
                let (min, max) = file.time_range();
                min >= Timestamp::new_second(start) && max < Timestamp::new_second(start + 3600)
            })
            .collect::<Vec<_>>();
        if expect_split {
            assert!(window_files.len() > 1, "each window must split by size");
            assert_eq!(
                window_files.len() as u64,
                window_files
                    .iter()
                    .map(|file| file.size())
                    .sum::<u64>()
                    .div_ceil(max_output_size)
            );
        } else {
            assert_eq!(1, window_files.len(), "zero must disable size splitting");
        }
        let mut ranges = window_files
            .iter()
            .map(|file| file.primary_key_range(&primary_key_mapper).unwrap())
            .collect::<Vec<_>>();
        ranges.sort_unstable();
        assert!(ranges.windows(2).all(|pair| pair[0].1 < pair[1].0));
    }
    assert!(files.iter().all(|file| {
        let (min, max) = file.time_range();
        min.value() / 3_600_000 == max.value() / 3_600_000
    }));

    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let after = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        sort_batches_and_print(&before, &["tag_0", "ts"]),
        sort_batches_and_print(&after, &["tag_0", "ts"])
    );

    // Fresh size-split outputs have disjoint series and must not look like
    // independently written files sharing a boundary key to the TWCS picker.
    // Raise the tiny split threshold so an overlap merge would be eligible by
    // size; otherwise the output-count guard alone would reject these files.
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: SetRegionOptions {
                    options: vec![SetRegionOption::Twsc(
                        "compaction.twcs.max_output_file_size".into(),
                        format!("{max_output_size}B"),
                    )],
                },
            }),
        )
        .await
        .unwrap();
    let output_ids: HashSet<_> = files.iter().map(|file| file.file_id()).collect();
    compact(&engine, region_id).await;
    let version = engine.get_region(region_id).unwrap().version();
    assert_eq!(
        output_ids,
        version.ssts.levels()[1]
            .files()
            .map(|file| file.file_id())
            .collect()
    );
}

/// Flush may collapse versions within one file, but compaction must not promote
/// them, even with no external overlaps or after rewriting a previous output.
#[rstest::rstest]
#[case(false, false)]
#[case(true, false)]
#[case(true, true)]
#[tokio::test]
async fn test_compaction_preserves_flush_sequences_across_generations(
    #[values(false, true)] flat_format: bool,
    #[case] append_mode: bool,
    #[case] preserve_row_sequence: bool,
) {
    let mut env = TestEnv::new().await;
    let config = MitoConfig {
        default_flat_format: flat_format,
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", &append_mode.to_string())
        .insert_option("preserve_row_sequence", &preserve_row_sequence.to_string())
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();
    let table_dir = request.table_dir.clone();
    let options = request.options.clone();
    let columns = crate::test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    async fn read_sequences(engine: &MitoEngine, region_id: RegionId) -> Vec<u64> {
        let region = engine.get_region(region_id).unwrap();
        let mut sequences = Vec::new();
        for file in region
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|l| l.files())
        {
            let mut reader = region
                .access_layer
                .read_sst(file.clone())
                .build()
                .await
                .unwrap()
                .unwrap();
            while let Some(batch) = reader.next_record_batch().await.unwrap() {
                sequences.extend_from_slice(
                    batch
                        .column(batch.num_columns() - 2)
                        .as_primitive::<datatypes::arrow::datatypes::UInt64Type>()
                        .values(),
                );
            }
        }
        sequences.sort_unstable();
        sequences
    }

    let mut expected = Vec::new();
    for generation in 0..=2 {
        // Interleaving time ranges exercise a merge without duplicate rows.
        let rows = [generation, generation + 10]
            .into_iter()
            .flat_map(|ts| build_rows_for_key("a", ts, ts + 1, 0))
            .collect();
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: columns.clone(),
                rows,
            },
        )
        .await;
        flush(&engine, region_id).await;
        let max = (generation * 2 + 2) as u64;
        expected.extend(if preserve_row_sequence {
            [max - 1, max]
        } else {
            [max, max]
        });
        assert_eq!(expected, read_sequences(&engine, region_id).await);
        if generation == 0 {
            continue;
        }
        engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest {
                    options: api::v1::region::compact_request::Options::StrictWindow(
                        api::v1::region::StrictWindow {
                            window_seconds: 3600,
                        },
                    ),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        let version = engine.get_region(region_id).unwrap().version();
        let files: Vec<_> = version
            .ssts
            .levels()
            .iter()
            .flat_map(|l| l.files())
            .collect();
        assert_eq!(
            1,
            files.len(),
            "generation {generation} must merge all inputs"
        );
        assert_eq!(
            preserve_row_sequence,
            files[0].meta_ref().preserve_row_sequence
        );
        assert_eq!(Some(max), files[0].meta_ref().sequence.map(|s| s.get()));
        assert_eq!(
            expected,
            read_sequences(&engine, region_id).await,
            "generation {generation}"
        );
    }
    let engine = env.reopen_engine(engine, config).await;
    crate::test_util::reopen_region(&engine, region_id, table_dir, false, options).await;
    assert_eq!(expected, read_sequences(&engine, region_id).await);
}

/// A flush whose encoder keeps the memtable's own numbers proves them; one that
/// stamps a uniform sequence does not, and a merge inherits only proved inputs.
#[rstest::rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn test_flush_and_compaction_row_sequence_provenance(#[case] preserve_row_sequence: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", &preserve_row_sequence.to_string())
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();
    let columns = crate::test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for start in [0, 10] {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: columns.clone(),
                rows: build_rows_for_key("a", start, start + 2, 0),
            },
        )
        .await;
        flush(&engine, region_id).await;
    }

    let version = engine.get_region(region_id).unwrap().version();
    let flushed: Vec<_> = version.ssts.levels()[0].files().collect();
    assert_eq!(2, flushed.len());
    assert!(
        flushed
            .iter()
            .all(|file| file.meta_ref().has_original_row_sequences() == preserve_row_sequence)
    );

    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: api::v1::region::compact_request::Options::StrictWindow(
                    api::v1::region::StrictWindow {
                        window_seconds: 3600,
                    },
                ),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let version = engine.get_region(region_id).unwrap().version();
    let merged: Vec<_> = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .collect();
    assert_eq!(
        1,
        merged.len(),
        "the strict window must merge both flushed files"
    );
    assert_eq!(
        preserve_row_sequence,
        merged[0].meta_ref().has_original_row_sequences()
    );
}

#[tokio::test]
async fn test_partial_compaction_preserves_delete_order_flat() {
    assert_partial_compaction_preserves_delete_order(true).await;
}

#[tokio::test]
async fn test_partial_compaction_preserves_delete_order_primary_key() {
    assert_partial_compaction_preserves_delete_order(false).await;
}

/// A newer unrelated input must not promote an old Put above an unselected Delete.
/// All files fit in the same one-hour window; no cross-window SST is required.
async fn assert_partial_compaction_preserves_delete_order(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(1, 1);
    let (engine, columns) = env_for_manual_compaction(&mut env, region_id, flat_format).await;

    put_and_flush(&engine, region_id, &columns, 10..16).await;
    let mut deletes = build_rows_for_key("a", 10, 16, 0);
    // Distinct keys keep the Delete SST large even after compression, so the
    // byte-balance rule excludes it without fabricating FileMeta sizes.
    let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(0);
    for _ in 0..3000 {
        deletes.extend(build_rows_for_key(
            &format!("{:032x}", rand::Rng::random::<u128>(&mut rng)),
            1,
            2,
            0,
        ));
    }
    engine
        .handle_request(
            region_id,
            RegionRequest::Delete(RegionDeleteRequest {
                rows: Rows {
                    schema: columns.clone(),
                    rows: deletes,
                },
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    flush(&engine, region_id).await;
    // These newer writes are legitimate, but must not change the version of 10..16.
    for i in 10..25 {
        put_and_flush(&engine, region_id, &columns, i * 10..i * 10 + 6).await;
    }

    let region = engine.get_region(region_id).unwrap();
    let table_dir = region.table_dir().to_string();
    let version = region.version();
    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .collect::<Vec<_>>();
    assert_eq!(17, files.len());
    assert!(files.iter().all(|file| {
        file.time_range().0 >= Timestamp::new_millisecond(0)
            && file.time_range().1 < Timestamp::new_millisecond(3_600_000)
    }));
    let delete_file = files
        .iter()
        .find(|file| file.meta_ref().num_rows == 3006)
        .unwrap();
    let delete_id = delete_file.file_id();
    let delete_sequence = delete_file.meta_ref().sequence;
    let old_ids = files
        .iter()
        .map(|file| file.file_id())
        .collect::<HashSet<_>>();
    let before = collect_stream_ts(
        engine
            .scanner(region_id, ScanRequest::default())
            .await
            .unwrap()
            .scan()
            .await
            .unwrap(),
    )
    .await;
    let expected = (10..25)
        .flat_map(|i| (i * 10..i * 10 + 6).map(|ts| ts * 1000))
        .collect::<Vec<i64>>();
    assert_eq!(
        expected, before,
        "the Delete must hide old rows before compaction"
    );

    compact(&engine, region_id).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    let current_ids = scanner.file_ids();
    assert_eq!(
        2,
        current_ids.len(),
        "the 16 small inputs must merge, leaving the large Delete SST"
    );
    assert!(current_ids.contains(&delete_id));
    assert_eq!(
        1,
        current_ids.iter().filter(|id| old_ids.contains(id)).count()
    );
    let after = collect_stream_ts(scanner.scan().await.unwrap()).await;

    let current = region.version();
    let output = current
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .find(|file| !old_ids.contains(&file.file_id()))
        .unwrap();
    let mut reader = region
        .access_layer
        .read_sst(output.clone())
        .build()
        .await
        .unwrap()
        .unwrap();
    let batch = reader.next_record_batch().await.unwrap().unwrap();
    let output_sequences = batch
        .column(batch.num_columns() - 2)
        .as_primitive::<datatypes::arrow::datatypes::UInt64Type>();
    let first_output_sequence = output_sequences.value(0);

    crate::test_util::reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let reopened = collect_stream_ts(
        engine
            .scanner(region_id, ScanRequest::default())
            .await
            .unwrap()
            .scan()
            .await
            .unwrap(),
    )
    .await;
    let resurrected = after
        .iter()
        .filter(|ts| (10_000..16_000).contains(*ts))
        .collect::<Vec<_>>();
    assert!(
        after == expected && reopened == expected,
        "partial compaction changed delete ordering (flat_format={flat_format}, unselected Delete sequence={delete_sequence:?}, first output row sequence={first_output_sequence}); expected rows={}, after rows={}, reopened rows={}, resurrected timestamps={resurrected:?}",
        expected.len(),
        after.len(),
        reopened.len()
    );
}

/// Exercise the small-L1 fallback with real SST sizes, preserved tombstones,
/// and both layouts. No fabricated file metadata or hand-picked merge inputs.
#[rstest::rstest]
#[tokio::test]
async fn test_inactive_small_l1_compaction_preserves_large_peer(
    #[values(false, true)] flat_format: bool,
    #[values(3600, 7200)] active_ts: usize,
) {
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(1, 1);
    let (engine, columns) = env_for_manual_compaction(&mut env, region_id, flat_format).await;
    let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(41);
    let mut old_rows = build_rows_for_key("m", 10, 16, 0);
    for _ in 0..30_000 {
        old_rows.extend(build_rows_for_key(
            &format!("a{:032x}", rand::Rng::random::<u128>(&mut rng)),
            1,
            2,
            0,
        ));
    }
    for _ in 0..2 {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: columns.clone(),
                rows: old_rows.clone(),
            },
        )
        .await;
        flush(&engine, region_id).await;
    }
    compact(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let table_dir = region.table_dir().to_string();
    let large = region.version().ssts.levels()[1]
        .files()
        .next()
        .unwrap()
        .clone();
    const OUTPUT_SIZE: u64 = 64 * 1024;
    assert!(large.size() > 8 * OUTPUT_SIZE);
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: SetRegionOptions {
                    options: vec![
                        SetRegionOption::Twsc(
                            "compaction.twcs.max_output_file_size".into(),
                            "64KiB".into(),
                        ),
                        SetRegionOption::Twsc(
                            "compaction.twcs.inactive_window.l1_merge_trigger".into(),
                            "2".into(),
                        ),
                    ],
                },
            }),
        )
        .await
        .unwrap();

    // Each pair of L0 files becomes one small L1. The first contains a Delete
    // masking the large SST; later pairs update other rows in its key/time box.
    for ts in 10..14 {
        for _ in 0..2 {
            let rows = Rows {
                schema: columns.clone(),
                rows: build_rows_for_key("m", ts, ts + 2, ts),
            };
            if ts == 10 {
                engine
                    .handle_request(
                        region_id,
                        RegionRequest::Delete(RegionDeleteRequest {
                            rows,
                            hint: None,
                            partition_expr_version: None,
                        }),
                    )
                    .await
                    .unwrap();
            } else {
                put_rows(&engine, region_id, rows).await;
            }
            flush(&engine, region_id).await;
        }
        compact(&engine, region_id).await;
    }
    put_and_flush(&engine, region_id, &columns, active_ts..active_ts + 1).await;
    let version = region.version();
    let small = version.ssts.levels()[1]
        .files()
        .filter(|file| file.file_id() != large.file_id())
        .collect::<Vec<_>>();
    assert_eq!(4, small.len());
    assert!(small.iter().all(|file| file.size() <= OUTPUT_SIZE / 4));
    let small_ids = small
        .iter()
        .map(|file| file.file_id())
        .collect::<HashSet<_>>();
    let pick = preview_regular_compaction(&engine, region_id).await;
    assert_eq!(1, pick.outputs.len());
    assert_eq!(
        small_ids,
        pick.outputs[0]
            .inputs
            .iter()
            .map(|file| file.file_id())
            .collect()
    );
    assert!(!pick.outputs[0].filter_deleted);
    let before = RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap()
    .pretty_print()
    .unwrap();

    // Even manual cleanup cannot rewrite the dominant peer within the closed
    // merge's output bound, so it executes the same small-only fallback.
    compact(&engine, region_id).await;
    let version = region.version();
    let l1 = version.ssts.levels()[1].files().collect::<Vec<_>>();
    assert_eq!(2, l1.len());
    assert!(l1.iter().any(|file| file.file_id() == large.file_id()));
    let output = l1
        .iter()
        .find(|file| file.file_id() != large.file_id())
        .unwrap();
    assert!(!small_ids.contains(&output.file_id()));
    assert_eq!(1, count_sst_deletes(&engine, region_id, output).await);
    let after = RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap()
    .pretty_print()
    .unwrap();
    assert_eq!(before, after);
    crate::test_util::reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let reopened = RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap()
    .pretty_print()
    .unwrap();
    assert_eq!(before, reopened);
}

/// Region fixture containing only identifiers, so it cannot pin an old SST snapshot.
struct CompactionTestRegion {
    region_id: RegionId,
    table_dir: String,
    path_type: PathType,
}

/// Scan observations from one version, without retaining the scanner or its SST handles.
struct CompactionScanResult {
    file_ids: HashSet<RegionFileId>,
    timestamps: Vec<i64>,
}

impl CompactionTestRegion {
    async fn create(engine: &MitoEngine, region_id: RegionId, ranges: &[Range<usize>]) -> Self {
        let create = CreateRequestBuilder::new().build();
        let fixture = Self {
            region_id,
            table_dir: create.table_dir.clone(),
            path_type: create.path_type,
        };
        let columns = crate::test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        for rows in ranges {
            put_and_flush(engine, region_id, &columns, rows.clone()).await;
        }
        fixture
    }

    fn start_compaction(
        &self,
        engine: &MitoEngine,
    ) -> tokio::task::JoinHandle<Result<RegionResponse, BoxedError>> {
        let engine = engine.clone();
        let region_id = self.region_id;
        tokio::spawn(async move {
            engine
                .handle_request(region_id, strict_window_request(60, Some(2)))
                .await
        })
    }

    async fn scanner(&self, engine: &MitoEngine) -> crate::read::scan_region::Scanner {
        engine
            .scanner(self.region_id, ScanRequest::default())
            .await
            .unwrap()
    }

    async fn file_ids(&self, engine: &MitoEngine) -> HashSet<RegionFileId> {
        self.scanner(engine).await.file_ids().into_iter().collect()
    }

    async fn scan(&self, engine: &MitoEngine) -> CompactionScanResult {
        let scanner = self.scanner(engine).await;
        let file_ids = scanner.file_ids().into_iter().collect();
        let timestamps = collect_stream_ts(scanner.scan().await.unwrap()).await;
        CompactionScanResult {
            file_ids,
            timestamps,
        }
    }

    async fn open(&self, engine: &MitoEngine) {
        engine
            .handle_request(
                self.region_id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: String::new(),
                    table_dir: self.table_dir.clone(),
                    path_type: self.path_type,
                    options: Default::default(),
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
    }

    async fn reopen(&self, engine: &MitoEngine) {
        engine
            .handle_request(
                self.region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        self.open(engine).await;
    }
}

fn strict_window_request(window_seconds: i64, parallelism: Option<u32>) -> RegionRequest {
    RegionRequest::Compact(RegionCompactRequest {
        options: api::v1::region::compact_request::Options::StrictWindow(
            api::v1::region::StrictWindow { window_seconds },
        ),
        parallelism,
        ..Default::default()
    })
}

/// Picks every SST the way a datanode does for a remote job.
fn serialized_pick_of_all_files(
    engine: &MitoEngine,
    region_id: RegionId,
) -> crate::compaction::picker::SerializedPickerOutput {
    let version = engine.get_region(region_id).unwrap().version();
    (&crate::compaction::picker::PickerOutput {
        outputs: vec![crate::compaction::CompactionOutput {
            output_level: 1,
            inputs: version
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files.values().cloned())
                .collect(),
            filter_deleted: true,
            flushed_sequence: version.flushed_sequence,
            output_time_range: None,
            unselected_ranges: None,
        }],
        time_window_size: 3600,
        ..Default::default()
    })
        .into()
}

/// Runs `picked` on a region opened from its manifest, then reopens the region on the engine.
/// The engine closes the region first: its background jobs write the same manifest.
async fn compact_remotely(
    env: &TestEnv,
    engine: &MitoEngine,
    region_id: RegionId,
    create: &store_api::region_request::RegionCreateRequest,
    picked: crate::compaction::picker::SerializedPickerOutput,
) {
    use crate::compaction::compactor::{
        CompactionRegionOpener, Compactor, DefaultCompactor, OpenCompactionRegionRequest,
    };
    use crate::compaction::picker::PickerOutput;

    let region = engine.get_region(region_id).unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(store_api::region_request::RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    let mut config = MitoConfig::default();
    config.index.aux_path = env.data_home().join("remote").display().to_string();
    let job = CompactionRegionOpener::new(config, env.get_object_store_manager().unwrap())
        .await
        .unwrap()
        .open(
            &OpenCompactionRegionRequest {
                region_id,
                table_dir: region.table_dir().to_string(),
                path_type: region.path_type(),
                region_options: region.version().options.clone(),
                max_parallelism: 1,
                plugins: Default::default(),
            },
            either::Either::Left(Default::default()),
        )
        .await
        .unwrap();
    let picked = PickerOutput::from_serialized(picked, crate::test_util::new_noop_file_purger());
    let compactor = DefaultCompactor::new_with_cancel_token(Default::default());
    let merged = compactor.merge_ssts(&job, picked).await.unwrap();
    compactor.update_manifest(&job, merged).await.unwrap();
    crate::test_util::reopen_region(
        engine,
        region_id,
        create.table_dir.clone(),
        true,
        create.options.clone(),
    )
    .await;
    job.stop_purger_scheduler().await.unwrap();
}

/// Reads the row sequences of a Narthex SST by timestamp in milliseconds.
async fn narthex_row_sequences(region: &MitoRegionRef, file: &FileHandle) -> BTreeMap<i64, u64> {
    use datatypes::arrow::datatypes::UInt64Type;
    use futures::TryStreamExt;

    use crate::series_index::format::{SamplesFormatReader, SamplesReadRequest};
    use crate::series_index::samples::reader::SamplesReader;

    let batches = SamplesReader::open(
        region.access_layer.object_store().clone(),
        file.clone(),
        &region.access_layer.build_region_dir(region.region_id),
    )
    .await
    .unwrap()
    .read(SamplesReadRequest {
        projection: vec!["ts".to_string(), "__sequence".to_string()],
        ..Default::default()
    })
    .unwrap()
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            let ts = batch.column_by_name("ts").unwrap();
            let sequences = batch.column_by_name("__sequence").unwrap();
            ts.as_primitive::<TimestampMillisecondType>()
                .values()
                .iter()
                .copied()
                .zip(sequences.as_primitive::<UInt64Type>().values().to_vec())
        })
        .collect()
}

/// The executor reads both kinds of input and independently publishes the two
/// outputs. The datanode that flushed the inputs has no shared cache.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn remote_narthex_compaction_and_series_merge_share_their_outputs() {
    use crate::cache::remote_cache::{ObjectKind, RemoteCacheRef};
    use crate::cache::test_util::InMemoryRemoteCache;
    use crate::compaction::compactor::{
        CompactionRegionOpener, Compactor, DefaultCompactor, OpenCompactionRegionRequest,
    };
    use crate::compaction::picker::PickerOutput;
    use crate::series_index::SeriesIndexMergeInput;
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{sparse_metric_create_request, sparse_metric_put};

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 1);
    let mut create = sparse_metric_create_request("narthex");
    create
        .options
        .insert("compaction.type".into(), "twcs".into());
    create
        .options
        .insert("compaction.twcs.time_window".into(), "36500d".into());
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let key = new_sparse_primary_key(&["a"], &region.metadata(), 42, 7);
    // Three inputs satisfy the remote merge minimum but stay below automatic fan-in.
    for ts in [1000, 2000, 3000] {
        engine
            .handle_request(region_id, sparse_metric_put(key.clone(), ts, Some(1.0)))
            .await
            .unwrap();
        flush(&engine, region_id).await;
    }
    let version = region.version();
    let cache = Arc::new(InMemoryRemoteCache::default());
    let plugins = common_base::Plugins::new();
    plugins.insert::<RemoteCacheRef>(cache.clone());
    let request = OpenCompactionRegionRequest {
        region_id,
        table_dir: region.table_dir().to_string(),
        path_type: region.path_type(),
        region_options: version.options.clone(),
        max_parallelism: 1,
        plugins,
    };
    let mut config = MitoConfig::default();
    config.index.aux_path = env.data_home().join("remote").display().to_string();
    let opener = CompactionRegionOpener::new(config, env.get_object_store_manager().unwrap())
        .await
        .unwrap();
    let index_job = opener.open_series_index_merge(&request).await.unwrap();
    let index = index_job
        .merge_series_indexes(&SeriesIndexMergeInput {
            inputs: version
                .ssts
                .series_indexes()
                .values()
                .map(|file| file.meta_ref().clone())
                .collect(),
            expected_schema_version: version.metadata.schema_version,
            expected_partition_expr_version: version.metadata.partition_expr_version,
            output_file_id: store_api::storage::FileId::random(),
            expires_at_millis: i64::MAX,
        })
        .await
        .unwrap();
    let job = opener
        .open(&request, either::Either::Left(Default::default()))
        .await
        .unwrap();
    let mut picked = PickerOutput::from_serialized(
        serialized_pick_of_all_files(&engine, region_id),
        crate::test_util::new_noop_file_purger(),
    );
    picked.time_window_size = 36500 * 86400;
    picked.cache_window_start = Some(0);
    let compactor = DefaultCompactor::new_with_cancel_token(Default::default());
    let output = compactor.merge_ssts(&job, picked).await.unwrap();
    assert_eq!(output.files_to_add.len(), 1);
    let reads = cache.queries();
    for kind in [ObjectKind::NarthexSamples, ObjectKind::NarthexSeriesIndex] {
        assert!(
            reads
                .iter()
                .any(|read| read.object_kind == kind && read.physical_region_id == region_id)
        );
    }
    let dir = region.access_layer.build_region_dir(region_id);
    let parts = output
        .files_to_add
        .iter()
        .chain([&index.new_index])
        .flat_map(|file| file.narthex_objects(&dir).unwrap())
        .collect::<Vec<_>>();
    cache.wait_published(parts.len()).await;
    let published = cache
        .published()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    for (path, size) in parts {
        let bytes = region
            .access_layer
            .object_store()
            .read(&path)
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(size, bytes.len() as u64);
        assert_eq!(published[&path], bytes);
    }
    job.stop_purger_scheduler().await.unwrap();
    engine.stop().await.unwrap();
}

/// A merge that no other SST overlaps drops row sequences.
#[tokio::test]
async fn test_narthex_compaction_drops_row_sequences_without_overlaps() {
    use datatypes::arrow::datatypes::Float64Type;

    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{sparse_metric_create_request, sparse_metric_put};

    for (region_id, strict_window, remote) in [
        (RegionId::new(1, 1), false, false),
        (RegionId::new(1, 2), true, false),
        (RegionId::new(1, 3), false, true),
    ] {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            })
            .await;
        let mut create = sparse_metric_create_request("narthex");
        for (key, value) in [("type", "twcs"), ("twcs.time_window", "1h")] {
            create
                .options
                .insert(format!("compaction.{key}"), value.to_string());
        }
        engine
            .handle_request(region_id, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
        let mut region = engine.get_region(region_id).unwrap();
        let key = new_sparse_primary_key(&["a"], &region.metadata(), 42, 7);
        let put = async |ts, value| {
            engine
                .handle_request(region_id, sparse_metric_put(key.clone(), ts, Some(value)))
                .await
                .unwrap();
            flush(&engine, region_id).await;
        };
        for (ts, value) in [(1000, 1.0), (2000, 2.0), (3000, 3.0), (1000, 10.0)] {
            put(ts, value).await;
        }
        if remote {
            let picked = serialized_pick_of_all_files(&engine, region_id);
            compact_remotely(&env, &engine, region_id, &create, picked).await;
            region = engine.get_region(region_id).unwrap();
        } else if strict_window {
            engine
                .handle_request(region_id, strict_window_request(3600, None))
                .await
                .unwrap();
        } else {
            compact(&engine, region_id).await;
        }

        let version = region.version();
        let files = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
            .collect::<Vec<_>>();
        let [file] = files.as_slice() else {
            panic!("expected one merged file, got {}", files.len());
        };
        let file_sequence = file.meta_ref().sequence.unwrap().get();
        let sequences = narthex_row_sequences(&region, file).await;
        let sequences = sequences.into_values().collect::<HashSet<_>>();
        assert_eq!(HashSet::from([file_sequence]), sequences);

        // A later write still replaces the merged row.
        put(2000, 20.0).await;
        let stream = engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap();
        let mut rows = RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .iter()
            .flat_map(|batch| {
                let batch = batch.df_record_batch();
                let ts = batch
                    .column_by_name("ts")
                    .unwrap()
                    .as_primitive::<TimestampMillisecondType>();
                let value = batch
                    .column_by_name("field_0")
                    .unwrap()
                    .as_primitive::<Float64Type>();
                (0..batch.num_rows())
                    .map(|i| (ts.value(i), value.value(i)))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        rows.sort_by_key(|row| row.0);
        assert_eq!(vec![(1000, 10.0), (2000, 20.0), (3000, 3.0)], rows);
        engine.stop().await.unwrap();
    }
}

/// A merge next to an SST that shares one of its timestamps drops the row sequences elsewhere and
/// keeps the ones at that timestamp, where the other SST holds a newer version.
#[rstest::rstest]
#[case::known_ranges(true)]
#[case::from_older_datanode(false)]
#[tokio::test]
async fn test_narthex_compaction_keeps_row_sequences_inside_unselected_ssts(
    #[case] known_ranges: bool,
) {
    use datatypes::arrow::datatypes::Float64Type;

    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{sparse_metric_create_request, sparse_metric_put};

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let mut create = sparse_metric_create_request("narthex");
    for (key, value) in [("type", "twcs"), ("twcs.time_window", "1h")] {
        create
            .options
            .insert(format!("compaction.{key}"), value.to_string());
    }
    engine
        .handle_request(region_id, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    let key = new_sparse_primary_key(
        &["a"],
        &engine.get_region(region_id).unwrap().metadata(),
        42,
        7,
    );
    // The middle SST is newer than the first one and older than the last one.
    for rows in [
        [(1000, 1.0), (2000, 2.0)].as_slice(),
        &[(2000, 20.0)],
        &[(3000, 3.0)],
    ] {
        for (ts, value) in rows {
            engine
                .handle_request(region_id, sparse_metric_put(key.clone(), *ts, Some(*value)))
                .await
                .unwrap();
        }
        flush(&engine, region_id).await;
    }

    let version = engine.get_region(region_id).unwrap().version();
    let shared = (
        Timestamp::new_millisecond(2000),
        Timestamp::new_millisecond(2000),
    );
    let (unselected, inputs): (Vec<_>, Vec<_>) = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values().cloned())
        .partition(|file| file.time_range() == shared);
    assert_eq!((1, 2), (unselected.len(), inputs.len()));
    let picked = (&crate::compaction::picker::PickerOutput {
        outputs: vec![crate::compaction::CompactionOutput {
            output_level: 1,
            inputs,
            filter_deleted: false,
            flushed_sequence: version.flushed_sequence,
            output_time_range: None,
            unselected_ranges: known_ranges.then(|| vec![shared]),
        }],
        time_window_size: 3600,
        ..Default::default()
    })
        .into();
    compact_remotely(&env, &engine, region_id, &create, picked).await;

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let merged = version.ssts.levels()[1].files.values().next().unwrap();
    let last = merged.meta_ref().sequence.unwrap().get();
    let sequences = narthex_row_sequences(&region, merged).await;
    assert_eq!(last, sequences[&3000]);
    assert!(sequences[&2000] < unselected[0].meta_ref().sequence.unwrap().get());
    assert_eq!(known_ranges, sequences[&1000] == last);

    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let mut values = RecordBatches::try_collect(stream)
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            batch
                .df_record_batch()
                .column_by_name("field_0")
                .unwrap()
                .as_primitive::<Float64Type>()
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    values.sort_by(f64::total_cmp);
    assert_eq!(vec![1.0, 3.0, 20.0], values);
    engine.stop().await.unwrap();
}

/// An imported SST gets a higher sequence than the last flush and than rows still in the memtable.
/// Merging it with an older SST must neither lift the old rows above pending ones nor hide them
/// from a snapshot taken before the import.
#[rstest::rstest]
#[case::pending_rows(true, false)]
#[case::flushed(false, false)]
#[case::flushed_before_remote_open(true, true)]
#[tokio::test]
async fn test_narthex_compaction_after_import_keeps_row_visibility(
    #[case] pending: bool,
    #[case] remote: bool,
) {
    use datatypes::arrow::datatypes::Float64Type;

    use crate::manifest::action::RegionEdit;
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{sparse_metric_create_request, sparse_metric_put};

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            min_compaction_interval: Duration::from_secs(3600),
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let source = RegionId::new(1, 1);
    let target = RegionId::new(1, 2);
    let mut create = sparse_metric_create_request("narthex");
    for (key, value) in [("type", "twcs"), ("twcs.time_window", "1h")] {
        create
            .options
            .insert(format!("compaction.{key}"), value.to_string());
    }
    for region_id in [source, target] {
        engine
            .handle_request(region_id, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
    }
    let key = new_sparse_primary_key(
        &["a"],
        &engine.get_region(source).unwrap().metadata(),
        42,
        7,
    );
    let put = async |region_id, ts, value| {
        engine
            .handle_request(region_id, sparse_metric_put(key.clone(), ts, Some(value)))
            .await
            .unwrap();
    };
    for ts in [2000, 3000, 4000] {
        put(source, ts, 1.0).await;
        flush(&engine, source).await;
    }
    put(target, 1000, 1.0).await;
    flush(&engine, target).await;
    if pending {
        put(target, 1000, 10.0).await;
    }
    // The import raises the committed sequence only, so this snapshot stays readable.
    let snapshot = || ScanRequest {
        snapshot_on_scan: true,
        memtable_max_sequence: Some(1),
        ..Default::default()
    };

    let manifest = engine
        .get_region(source)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    engine
        .edit_region(
            target,
            RegionEdit {
                files_to_add: manifest.files.values().cloned().collect(),
                series_indexes_to_add: manifest.series_indexes.values().cloned().collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let values = async |request| {
        let stream = engine.scan_to_stream(target, request).await.unwrap();
        let mut values = RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .iter()
            .flat_map(|batch| {
                batch
                    .df_record_batch()
                    .column_by_name("field_0")
                    .unwrap()
                    .as_primitive::<Float64Type>()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        values.sort_by(f64::total_cmp);
        values
    };
    assert_eq!(vec![1.0], values(snapshot()).await);
    if remote {
        // The job was picked before the pending row was flushed, and opens the region after.
        let picked = serialized_pick_of_all_files(&engine, target);
        flush(&engine, target).await;
        compact_remotely(&env, &engine, target, &create, picked).await;
        assert_eq!(
            vec![1.0, 1.0, 1.0, 10.0],
            values(ScanRequest::default()).await
        );
        engine.stop().await.unwrap();
        return;
    }
    compact(&engine, target).await;

    let version = engine.get_region(target).unwrap().version();
    let num_files: usize = version.ssts.levels().iter().map(|l| l.files.len()).sum();
    assert_eq!(1, num_files);
    assert_eq!(pending, !version.memtables.is_empty());
    assert_eq!(vec![1.0], values(snapshot()).await);
    let latest = if pending { 10.0 } else { 1.0 };
    assert_eq!(
        vec![1.0, 1.0, 1.0, latest],
        values(ScanRequest::default()).await
    );
    engine.stop().await.unwrap();
}

/// Pauses the first unit at merge or commit while observing sibling progress.
struct UnitVisibilityGate {
    first: std::sync::atomic::AtomicU64,
    at_commit: bool,
    entered: Notify,
    resume: Semaphore,
    applied: Notify,
    cancel_requested: Notify,
}

/// Occupies one pool slot and holds the target's first commit to expose dispatch order.
struct WindowPriorityGate {
    blocker: RegionId,
    target: RegionId,
    blocker_started: Notify,
    release_blocker: Semaphore,
    target_committed: Notify,
    release_target: Semaphore,
    target_started: std::sync::atomic::AtomicUsize,
    first_target_commit: AtomicBool,
}

/// Releases both background tasks if an assertion aborts the test.
struct WindowPriorityGuard(Arc<WindowPriorityGate>);

impl Drop for WindowPriorityGuard {
    fn drop(&mut self) {
        self.0.release_blocker.add_permits(1);
        self.0.release_target.add_permits(1);
    }
}

#[async_trait]
impl EventListener for WindowPriorityGate {
    async fn on_compaction_unit_merge_begin(&self, region_id: RegionId, _plan_id: u64) {
        if region_id == self.blocker {
            self.blocker_started.notify_one();
            self.release_blocker.acquire().await.unwrap().forget();
        } else if region_id == self.target {
            self.target_started.fetch_add(1, Ordering::SeqCst);
        }
    }

    async fn on_compaction_unit_committed(&self, region_id: RegionId, _plan_id: u64) {
        if region_id == self.target && self.first_target_commit.swap(false, Ordering::SeqCst) {
            self.target_committed.notify_one();
            self.release_target.acquire().await.unwrap().forget();
        }
    }
}

#[tokio::test]
async fn test_compaction_unit_newest_window_starts_first_with_one_available_slot() {
    let blocker = RegionId::new(46, 1);
    let target = RegionId::new(47, 1);
    let gate = Arc::new(WindowPriorityGate {
        blocker,
        target,
        blocker_started: Notify::new(),
        release_blocker: Semaphore::new(0),
        target_committed: Notify::new(),
        release_target: Semaphore::new(0),
        target_started: std::sync::atomic::AtomicUsize::new(0),
        first_target_commit: AtomicBool::new(true),
    });
    let guard = WindowPriorityGuard(gate.clone());
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with_time(
            MitoConfig {
                max_background_compactions: 2,
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            Arc::new(MockTimeProvider::new(1000)),
        )
        .await;
    for region_id in [blocker, target] {
        let create = CreateRequestBuilder::new()
            .insert_option("compaction.type", "twcs")
            .insert_option("compaction.twcs.time_window", "1h")
            .insert_option("compaction.twcs.trigger_file_num", "4")
            .insert_option("compaction.twcs.inactive_window_trigger_file_num", "4")
            .build();
        let columns = crate::test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        if region_id == blocker {
            put_and_flush(&engine, region_id, &columns, 0..2).await;
        } else {
            for window_start in [0, 3600] {
                for _ in 0..4 {
                    put_and_flush(&engine, region_id, &columns, window_start..window_start + 2)
                        .await;
                }
            }
        }
    }
    let region = engine.get_region(target).unwrap();
    let version = region.version();
    let (newest, older): (HashSet<_>, HashSet<_>) = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .map(|file| (file.meta_ref().file_id, file.time_range().0))
        .partition(|(_, start)| *start >= Timestamp::new_second(3600));
    assert_eq!(4, newest.len());
    assert_eq!(4, older.len());
    let blocker_engine = engine.clone();
    let blocked = tokio::spawn(async move {
        blocker_engine
            .handle_request(blocker, strict_window_request(3600, None))
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.blocker_started.notified())
        .await
        .unwrap();
    let target_engine = engine.clone();
    let compact = tokio::spawn(async move {
        target_engine
            .handle_request(
                target,
                RegionRequest::Compact(RegionCompactRequest {
                    parallelism: Some(2),
                    ..Default::default()
                }),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.target_committed.notified())
        .await
        .unwrap();
    assert_eq!(1, gate.target_started.load(Ordering::SeqCst));
    let manifest = region.region_ctx.manifest().await;
    assert!(
        newest
            .iter()
            .all(|(id, _)| !manifest.files.contains_key(id)),
        "the newest window must consume the only available execution slot"
    );
    assert!(older.iter().all(|(id, _)| manifest.files.contains_key(id)));
    drop(guard);
    tokio::time::timeout(Duration::from_secs(10), async {
        compact.await.unwrap().unwrap();
        blocked.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

/// Fails a selected SST close and records earlier outputs for cleanup assertions.
struct FailingUnitSstWriter {
    inner: object_store::layers::mock::Writer,
    path: String,
    remaining: Arc<std::sync::atomic::AtomicUsize>,
    finalized: Arc<std::sync::Mutex<Vec<String>>>,
}

impl object_store::layers::mock::Write for FailingUnitSstWriter {
    async fn write(
        &mut self,
        bytes: object_store::layers::mock::Buffer,
    ) -> object_store::layers::mock::Result<()> {
        self.inner.write(bytes).await
    }
    /// Injects failure at the configured close without publishing that SST.
    async fn close(
        &mut self,
    ) -> object_store::layers::mock::Result<object_store::layers::mock::Metadata> {
        let previous = self
            .remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        if previous == Ok(1) {
            return Err(object_store::layers::mock::Error::new(
                object_store::layers::mock::ErrorKind::Unexpected,
                "second unit SST failed",
            ));
        }
        let metadata = self.inner.close().await?;
        if previous.is_ok() {
            self.finalized.lock().unwrap().push(self.path.clone());
        }
        Ok(metadata)
    }
    async fn abort(&mut self) -> object_store::layers::mock::Result<()> {
        self.inner.abort().await
    }
}

fn failing_unit_sst_layer(
    remaining: Arc<std::sync::atomic::AtomicUsize>,
    finalized: Arc<std::sync::Mutex<Vec<String>>>,
) -> object_store::layers::mock::MockLayer {
    object_store::layers::mock::MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".parquet") {
                Box::new(FailingUnitSstWriter {
                    inner,
                    path: path.to_string(),
                    remaining: remaining.clone(),
                    finalized: finalized.clone(),
                })
            } else {
                inner
            }
        }))
        .build()
        .unwrap()
}

#[tokio::test]
async fn test_compaction_unit_failed_dependency_group_keeps_input_and_cleans_output() {
    let remaining = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let finalized = Arc::new(std::sync::Mutex::new(Vec::new()));
    let layer = failing_unit_sst_layer(remaining.clone(), finalized.clone());
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let config = MitoConfig {
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;
    let region_id = RegionId::new(43, 1);
    let test_region =
        CompactionTestRegion::create(&engine, region_id, std::slice::from_ref(&(0..122))).await;
    let original = test_region.file_ids(&engine).await;
    remaining.store(2, Ordering::SeqCst);
    let error = test_region
        .start_compaction(&engine)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    let current = test_region.scan(&engine).await;
    assert_eq!(original, current.file_ids);
    let expected = (0..122).map(|n| n * 1000).collect::<Vec<_>>();
    assert_eq!(expected, current.timestamps);
    let paths = finalized.lock().unwrap().clone();
    assert_eq!(
        1,
        paths.len(),
        "one output must have finished before the failing output"
    );
    let store = env.get_object_store().unwrap();
    for path in paths {
        assert!(
            !store.exists(&path).await.unwrap(),
            "abandoned output {path}"
        );
    }
    let engine = env.reopen_engine(engine, config).await;
    test_region.open(&engine).await;
    assert_eq!(expected, test_region.scan(&engine).await.timestamps);
}

#[rstest::rstest]
#[tokio::test]
async fn test_compaction_unit_applied_sibling_survives_failure_and_reopen(
    #[values(false, true)] flat_format: bool,
) {
    let remaining = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let finalized = Arc::new(std::sync::Mutex::new(Vec::new()));
    let layer = failing_unit_sst_layer(remaining.clone(), finalized.clone());
    let gate = Arc::new(UnitVisibilityGate::before_merge());
    let guard = UnitVisibilityGuard(gate.clone());
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let config = MitoConfig {
        default_flat_format: flat_format,
        max_background_compactions: 2,
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let engine = env
        .create_engine_with(config.clone(), None, Some(gate.clone()), None)
        .await;
    let region_id = RegionId::new(48, 1);
    // Disjoint input SSTs produce two independent units, not one dependency group.
    let test_region = CompactionTestRegion::create(&engine, region_id, &[0..2, 120..122]).await;
    let original = test_region.file_ids(&engine).await;
    assert_eq!(2, original.len());
    remaining.store(2, Ordering::SeqCst);
    let compact = test_region.start_compaction(&engine);
    // B is held before merge until A's manifest edit has been committed and applied.
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("unit B did not reach the merge gate");
    tokio::time::timeout(Duration::from_secs(10), gate.applied.notified())
        .await
        .expect("unit A did not apply independently of B");
    assert!(!compact.is_finished(), "request must still wait for B");
    assert_eq!(1, remaining.load(Ordering::SeqCst));
    let applied = test_region.scan(&engine).await;
    let applied_ids = applied.file_ids;
    assert_eq!(2, applied_ids.len());
    assert_eq!(1, applied_ids.intersection(&original).count());
    assert_eq!(1, applied_ids.difference(&original).count());
    let expected = vec![0, 1000, 120_000, 121_000];
    assert_eq!(expected, applied.timestamps);

    drop(guard);
    let error = tokio::time::timeout(Duration::from_secs(10), compact)
        .await
        .expect("compaction did not finish after B failed")
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    assert_eq!(0, remaining.load(Ordering::SeqCst));
    let failed = test_region.scan(&engine).await;
    assert_eq!(
        applied_ids, failed.file_ids,
        "B's failure must retain A's output and B's original input"
    );
    assert_eq!(expected, failed.timestamps);
    assert!(
        engine
            .get_region(region_id)
            .unwrap()
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files())
            .all(|file| !file.compacting())
    );
    let paths = finalized.lock().unwrap().clone();
    assert_eq!(1, paths.len());
    assert!(
        env.get_object_store()
            .unwrap()
            .exists(&paths[0])
            .await
            .unwrap()
    );

    let engine = tokio::time::timeout(Duration::from_secs(10), env.reopen_engine(engine, config))
        .await
        .expect("engine shutdown must not wait for a failed unit");
    test_region.reopen(&engine).await;
    let reopened = test_region.scan(&engine).await;
    assert_eq!(
        applied_ids, reopened.file_ids,
        "recovery must preserve the partial-success file set"
    );
    assert_eq!(expected, reopened.timestamps);
}

/// Holds one unit before merge and observes its sibling's task exit.
struct UnitReleaseListener {
    merge: Arc<UnitVisibilityGate>,
    released: Semaphore,
}

#[async_trait]
impl EventListener for UnitReleaseListener {
    async fn on_compaction_unit_merge_begin(&self, _region_id: RegionId, plan_id: u64) {
        self.merge.block_first(plan_id).await;
    }

    async fn on_compaction_result_notified(&self, _region_id: RegionId) {
        self.released.add_permits(1);
    }
}

/// Regression for #9067: a slow sibling must not pin a completed unit's old SSTs.
#[tokio::test]
async fn test_compaction_unit_releases_inputs_before_sibling_finishes() {
    let gate = Arc::new(UnitVisibilityGate::before_merge());
    let guard = UnitVisibilityGuard(gate.clone());
    let listener = Arc::new(UnitReleaseListener {
        merge: gate.clone(),
        released: Semaphore::new(0),
    });
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with(
            MitoConfig {
                max_background_compactions: 2,
                // A queued barrier can drain every preceding purge job.
                max_background_purges: 1,
                // TestEnv constructs its purge scheduler with flush concurrency.
                max_background_flushes: 1,
                min_compaction_interval: Duration::from_secs(3600),
                gc: crate::gc::GcConfig {
                    enable: false,
                    ..Default::default()
                },
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    let region_id = RegionId::new(49, 1);
    // The third unit starts only after a submitted unit exits; one sibling stays blocked.
    let test_region =
        CompactionTestRegion::create(&engine, region_id, &[0..2, 120..122, 240..242]).await;

    // Keep only IDs and paths, never a scanner, Version, or input FileHandle.
    let original = test_region.file_ids(&engine).await;
    assert_eq!(3, original.len());
    let paths: HashMap<_, _> = original
        .iter()
        .map(|id| {
            (
                *id,
                crate::sst::location::sst_file_path(
                    &test_region.table_dir,
                    *id,
                    test_region.path_type,
                ),
            )
        })
        .collect();
    let store = env.get_object_store().unwrap();
    for path in paths.values() {
        assert!(store.exists(path).await.unwrap());
    }

    let compact = test_region.start_compaction(&engine);
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .expect("unit B did not reach the merge gate");
    tokio::time::timeout(Duration::from_secs(10), listener.released.acquire_many(2))
        .await
        .expect("submitted and pending units did not exit while their sibling was blocked")
        .unwrap()
        .forget();
    assert!(!compact.is_finished());
    let current = test_region.file_ids(&engine).await;
    assert_eq!(3, current.len());
    assert_eq!(1, original.intersection(&current).count());
    assert_eq!(2, original.difference(&current).count());
    let blocked_input = *original.intersection(&current).next().unwrap();

    let drain_purges = || async {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        engine
            .purge_scheduler()
            .schedule(Box::pin(async move {
                let _ = sender.send(());
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), receiver)
            .await
            .expect("purge queue did not drain")
            .unwrap();
    };
    drain_purges().await;
    let mut retained_before_sibling_exit = Vec::new();
    for input in original.difference(&current) {
        if store.exists(&paths[input]).await.unwrap() {
            retained_before_sibling_exit.push(*input);
        }
    }
    assert!(store.exists(&paths[&blocked_input]).await.unwrap());

    // Finish B before asserting the regression, also checking that purging works at all.
    drop(guard);
    tokio::time::timeout(Duration::from_secs(10), compact)
        .await
        .expect("compaction did not finish after releasing B")
        .unwrap()
        .unwrap();
    drain_purges().await;
    for path in paths.values() {
        assert!(
            !store.exists(path).await.unwrap(),
            "input not purged: {path}"
        );
    }
    engine.stop().await.unwrap();
    assert!(
        retained_before_sibling_exit.is_empty(),
        "completed units exited and the purge queue drained, but their old inputs remained until the blocked sibling exited: {retained_before_sibling_exit:?}",
    );
}

impl UnitVisibilityGate {
    fn before_merge() -> Self {
        Self {
            first: std::sync::atomic::AtomicU64::new(u64::MAX),
            at_commit: false,
            entered: Notify::new(),
            resume: Semaphore::new(0),
            applied: Notify::new(),
            cancel_requested: Notify::new(),
        }
    }

    fn after_commit() -> Self {
        Self {
            at_commit: true,
            ..Self::before_merge()
        }
    }

    /// Blocks only the first arriving unit, leaving its siblings free to progress.
    async fn block_first(&self, id: u64) {
        if self
            .first
            .compare_exchange(u64::MAX, id, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.entered.notify_one();
            self.resume.acquire().await.unwrap().forget();
        }
    }
}

/// Releases the visibility gate even when a test exits through a panic.
struct UnitVisibilityGuard(Arc<UnitVisibilityGate>);

/// Holds one unit before merge and its sibling at commit for deterministic failure ordering.
struct UnitFailureGate {
    merge: Arc<UnitVisibilityGate>,
    commit: Arc<CompactionPlanningGate>,
}

#[async_trait]
impl EventListener for UnitFailureGate {
    async fn on_compaction_unit_merge_begin(&self, _region_id: RegionId, id: u64) {
        self.merge.block_first(id).await;
    }

    async fn on_compaction_commit_begin(&self, region_id: RegionId) {
        self.commit.on_compaction_commit_begin(region_id).await;
    }

    fn on_compaction_cancel_requested(&self, region_id: RegionId) {
        self.commit.on_compaction_cancel_requested(region_id);
    }

    async fn on_compaction_result_notified(&self, region_id: RegionId) {
        self.commit.on_compaction_result_notified(region_id).await;
    }
}

/// Distinguishes a rejected write from a lost reply after persistence.
#[derive(Clone, Copy)]
pub(super) enum ManifestWriteFailure {
    BeforeWrite,
    AfterWrite,
}

/// Injects manifest failures around a real storage write to verify output ownership.
struct FailingManifestWriter {
    inner: object_store::layers::mock::Writer,
    failure: ManifestWriteFailure,
}

impl ManifestWriteFailure {
    pub(super) fn writer(
        self,
        inner: object_store::layers::mock::Writer,
    ) -> object_store::layers::mock::Writer {
        Box::new(FailingManifestWriter {
            inner,
            failure: self,
        })
    }
}

impl object_store::layers::mock::Write for FailingManifestWriter {
    /// Rejects the pre-write case before any bytes reach the real writer.
    async fn write(
        &mut self,
        bytes: object_store::layers::mock::Buffer,
    ) -> object_store::layers::mock::Result<()> {
        if matches!(self.failure, ManifestWriteFailure::BeforeWrite) {
            return Err(object_store::layers::mock::Error::new(
                object_store::layers::mock::ErrorKind::Unsupported,
                "manifest write rejected before persistence",
            ));
        }
        self.inner.write(bytes).await
    }
    /// Persists the manifest before simulating a lost success reply.
    async fn close(
        &mut self,
    ) -> object_store::layers::mock::Result<object_store::layers::mock::Metadata> {
        self.inner.close().await?;
        Err(object_store::layers::mock::Error::new(
            object_store::layers::mock::ErrorKind::Unexpected,
            "lost manifest response after persistence",
        ))
    }
    async fn abort(&mut self) -> object_store::layers::mock::Result<()> {
        self.inner.abort().await
    }
}

#[rstest::rstest]
#[case::before_write(ManifestWriteFailure::BeforeWrite)]
#[case::after_write(ManifestWriteFailure::AfterWrite)]
#[tokio::test]
async fn test_compaction_unit_manifest_failure_preserves_outputs(
    #[case] failure: ManifestWriteFailure,
) {
    let armed = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let ssts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (inject, writes, paths) = (armed.clone(), attempts.clone(), ssts.clone());
    let layer = object_store::layers::mock::MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".parquet") {
                paths.lock().unwrap().push(path.to_string());
            }
            if path.contains("/manifest/") && path.contains(".json") {
                writes.fetch_add(1, Ordering::SeqCst);
                if inject.swap(false, Ordering::SeqCst) {
                    return failure.writer(inner);
                }
            }
            inner
        }))
        .build()
        .unwrap();
    let region_id = RegionId::new(44, 1);
    let gate = Arc::new(CompactionPlanningGate::new(region_id));
    let merge_gate = Arc::new(UnitVisibilityGate::before_merge());
    let merge_guard = UnitVisibilityGuard(merge_gate.clone());
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env
        .create_engine_with(
            MitoConfig {
                max_background_compactions: 2,
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            None,
            Some(Arc::new(UnitFailureGate {
                merge: merge_gate,
                commit: gate.clone(),
            })),
            None,
        )
        .await;
    let test_region = CompactionTestRegion::create(&engine, region_id, &[0..2, 120..122]).await;
    let original = test_region.file_ids(&engine).await;
    assert_eq!(2, original.len());
    let region = engine.get_region(region_id).unwrap();
    let version = region.region_ctx.manifest_version().await;
    ssts.lock().unwrap().clear();
    attempts.store(0, Ordering::SeqCst);
    armed.store(true, Ordering::SeqCst);
    let guard = gate.arm_commit();
    let compact = test_region.start_compaction(&engine);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_until_commit_entered())
        .await
        .unwrap();
    let sibling_guard = gate.arm_pending_ddl_dispatch();
    let ddl_engine = engine.clone();
    let truncate = tokio::spawn(async move {
        ddl_engine
            .handle_request(
                region_id,
                RegionRequest::Truncate(RegionTruncateRequest::All),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.wait_until_cancel_requested())
        .await
        .unwrap();
    drop(merge_guard);
    // Observe the cancelled sibling's exit before releasing the failing commit.
    // Its cancellation must neither finish the request nor mask the later I/O error.
    tokio::time::timeout(
        Duration::from_secs(10),
        gate.wait_until_pending_ddl_dispatch(),
    )
    .await
    .unwrap();
    assert!(!compact.is_finished());
    assert!(!truncate.is_finished());
    sibling_guard.release();
    guard.release();
    let error = tokio::time::timeout(Duration::from_secs(10), compact)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    let error = tokio::time::timeout(Duration::from_secs(10), truncate)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    assert_eq!(
        1,
        attempts.load(Ordering::SeqCst),
        "one failed publication, without automatic retry"
    );
    assert!(!armed.load(Ordering::SeqCst));
    assert_eq!(version, region.region_ctx.manifest_version().await);
    let scan = test_region.scan(&engine).await;
    assert_eq!(original, scan.file_ids, "failed edits must not be applied");
    assert_eq!(vec![0, 1000, 120_000, 121_000], scan.timestamps);
    assert!(
        region
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|l| l.files())
            .all(|f| !f.compacting())
    );
    let paths = ssts.lock().unwrap().clone();
    assert!(!paths.is_empty());
    let store = env.get_object_store().unwrap();
    let mut retained = 0;
    for path in paths {
        retained += usize::from(store.exists(&path).await.unwrap());
    }
    assert_eq!(
        usize::from(matches!(failure, ManifestWriteFailure::AfterWrite)),
        retained
    );
}

#[rstest::rstest]
#[case::rejected(ManifestWriteFailure::BeforeWrite)]
#[case::possibly_published(ManifestWriteFailure::AfterWrite)]
#[tokio::test]
async fn test_remote_manifest_failure_fences_only_ambiguous_writes(
    #[case] failure: ManifestWriteFailure,
) {
    use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};

    let armed = Arc::new(AtomicBool::new(false));
    let inject = armed.clone();
    let layer = object_store::layers::mock::MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, inner| {
            if path.contains("/manifest/")
                && path.contains(".json")
                && inject.swap(false, Ordering::SeqCst)
            {
                Box::new(FailingManifestWriter { inner, failure })
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(Default::default()).await;
    let region_id = RegionId::new(44, 2);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let ctx = &region.region_ctx;
    let edit = || RegionEdit {
        compaction_time_window: Some(Duration::from_secs(3600)),
        ..Default::default()
    };
    let action = || RegionMetaActionList::with_action(RegionMetaAction::Edit(edit()));
    let before = ctx.manifest_version().await;
    // A stale precondition is terminal for the remote unit, not for the region.
    // Its error would be classified as ambiguous if it came from the commit.
    let stale = ctx
        .manifest_writer()
        .remote_compaction(edit(), |_, _| {
            crate::error::StaleCompactionExecutionSnafu { region_id }.fail()
        })
        .await
        .unwrap_err();
    assert!(stale.may_have_persisted_manifest_update());
    assert!(!ctx.state_control_for_test().is_reload_pending());

    armed.store(true, Ordering::SeqCst);
    let error = ctx
        .manifest_writer()
        .remote_compaction(edit(), |_, _| Ok(()))
        .await
        .unwrap_err();
    let ambiguous = matches!(failure, ManifestWriteFailure::AfterWrite);
    assert_eq!(ambiguous, error.may_have_persisted_manifest_update());
    assert_eq!(ambiguous, ctx.state_control_for_test().is_reload_pending());
    let store = {
        let manager = ctx.manifest_lock_for_test().read().await;
        assert!(!manager.is_conditional_publication());
        assert_eq!(before, manager.manifest().manifest_version);
        assert_eq!(before + 1, manager.last_version());
        assert_eq!(ambiguous, manager.is_stopped());
        manager.store()
    };
    let deltas = store.fetch_manifests(before + 1, before + 2).await.unwrap();
    assert_eq!(usize::from(ambiguous), deltas.len());
    if let Some((version, bytes)) = deltas.first() {
        assert_eq!(before + 1, *version);
        assert_eq!(action(), RegionMetaActionList::decode(bytes).unwrap());
    }
    let sibling = ctx
        .manifest_writer()
        .remote_compaction(edit(), |_, _| Ok(()))
        .await;
    assert_eq!(ambiguous, sibling.is_err());
    engine.stop().await.unwrap();
}

impl Drop for UnitVisibilityGuard {
    fn drop(&mut self) {
        self.0.resume.add_permits(1);
    }
}

#[async_trait]
impl EventListener for UnitVisibilityGate {
    fn on_compaction_cancel_requested(&self, _region_id: RegionId) {
        self.cancel_requested.notify_one();
    }
    async fn on_compaction_unit_merge_begin(&self, _region_id: RegionId, id: u64) {
        if !self.at_commit {
            self.block_first(id).await;
        }
    }
    async fn on_compaction_unit_committed(&self, _region_id: RegionId, id: u64) {
        if self.at_commit {
            self.block_first(id).await;
        }
    }
    fn on_compaction_unit_applied(&self, _region_id: RegionId, _id: u64) {
        self.applied.notify_one();
    }
}

enum UnitInterleaving {
    SlowMerge,
    PendingApply,
    Truncate,
    Reopen,
}

#[rstest::rstest]
#[case::slow_merge(UnitInterleaving::SlowMerge)]
#[case::pending_apply(UnitInterleaving::PendingApply)]
#[case::truncate(UnitInterleaving::Truncate)]
#[case::reopen(UnitInterleaving::Reopen)]
#[tokio::test]
async fn test_compaction_unit_commit_and_apply_can_interleave(#[case] scenario: UnitInterleaving) {
    let gate = Arc::new(match scenario {
        UnitInterleaving::PendingApply | UnitInterleaving::Reopen => {
            UnitVisibilityGate::after_commit()
        }
        UnitInterleaving::SlowMerge | UnitInterleaving::Truncate => {
            UnitVisibilityGate::before_merge()
        }
    });
    let guard = UnitVisibilityGuard(gate.clone());
    let mut env = TestEnv::new().await;
    let config = MitoConfig {
        max_background_compactions: 2,
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let engine = env
        .create_engine_with(config.clone(), None, Some(gate.clone()), None)
        .await;
    let region_id = RegionId::new(42, 1);
    let test_region = CompactionTestRegion::create(&engine, region_id, &[0..2, 120..122]).await;
    // Keep this scanner explicitly: this scenario also verifies old query snapshots.
    let old = test_region.scanner(&engine).await;
    let old_ids = old.file_ids();
    assert_eq!(2, old.num_files());
    let task = test_region.start_compaction(&engine);
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), gate.applied.notified())
        .await
        .expect("sibling unit waited for another unit's merge or apply");
    let current = test_region.scan(&engine).await;
    let unchanged = current
        .file_ids
        .iter()
        .filter(|id| old_ids.contains(id))
        .count();
    assert_eq!(1, unchanged, "the ungated unit must already be visible");
    assert!(
        !task.is_finished(),
        "manual request finished before all units"
    );
    let mut expected = vec![0, 1000, 120_000, 121_000];
    assert_eq!(expected, current.timestamps);
    assert_eq!(expected, collect_stream_ts(old.scan().await.unwrap()).await);
    let truncate_task = if matches!(scenario, UnitInterleaving::Truncate) {
        let engine = engine.clone();
        let ddl = tokio::spawn(async move {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Truncate(RegionTruncateRequest::All),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), gate.cancel_requested.notified())
            .await
            .unwrap();
        assert!(!ddl.is_finished());
        assert!(!task.is_finished());
        Some(ddl)
    } else {
        None
    };
    if matches!(scenario, UnitInterleaving::Reopen) {
        test_region.reopen(&engine).await;
        assert_eq!(expected, test_region.scan(&engine).await.timestamps);
    }
    drop(guard);
    let result = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap();
    if let Some(ddl) = truncate_task {
        assert_eq!(StatusCode::Cancelled, result.unwrap_err().status_code());
        tokio::time::timeout(Duration::from_secs(10), ddl)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        expected.clear();
    } else if matches!(scenario, UnitInterleaving::Reopen) {
        assert_eq!(StatusCode::Cancelled, result.unwrap_err().status_code());
    } else {
        result.unwrap();
    }
    let completed = test_region.scan(&engine).await;
    assert!(completed.file_ids.iter().all(|id| !old_ids.contains(id)));
    assert_eq!(
        expected, completed.timestamps,
        "applying the delayed edit must preserve its sibling's result"
    );
    let engine = tokio::time::timeout(Duration::from_secs(10), env.reopen_engine(engine, config))
        .await
        .unwrap();
    test_region.open(&engine).await;
    assert_eq!(expected, test_region.scan(&engine).await.timestamps);
}

/// Real-engine regression for #9205: after a tag is added, compaction compares
/// primary key ranges across schema versions and must not resurrect a deleted row.
/// No synthetic file sizes, PK ranges, or manually selected compaction inputs.
#[rstest::rstest]
#[tokio::test]
async fn test_cross_schema_compaction_keeps_rows_deleted(
    #[values(false, true)] flat_format: bool,
    #[values(false, true)] cross_window: bool,
    #[values(None, Some(""))] tag_default: Option<&str>,
) {
    use api::v1::SemanticType;
    use api::v1::value::ValueData;
    use datatypes::prelude::{ConcreteDataType, Value};
    use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema as DataColumnSchema};
    use store_api::metadata::ColumnMetadata;
    use store_api::region_request::{AddColumn, AddColumnLocation, AlterKind};

    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(1, 1);
    let (engine, mut columns) = env_for_manual_compaction_with_window(
        &mut env,
        region_id,
        flat_format,
        if cross_window { "2h" } else { "1h" },
    )
    .await;
    let (target_ts, other_ts) = if cross_window { (3500, 3700) } else { (10, 1) };

    // Incompressible, distinct a* keys keep the old SST large enough for a
    // partial pick to leave it behind. Its maximum PK is exactly the victim b.
    let mut old_rows = build_rows_for_key("b", target_ts, target_ts + 1, 0);
    let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(0);
    for _ in 0..3000 {
        old_rows.extend(build_rows_for_key(
            &format!("a{:032x}", rand::Rng::random::<u128>(&mut rng)),
            other_ts,
            other_ts + 1,
            0,
        ));
    }
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: columns.clone(),
            rows: old_rows,
        },
    )
    .await;
    flush(&engine, region_id).await;
    let old_version = engine.get_region(region_id).unwrap().version();
    let old_files = old_version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .collect::<Vec<_>>();
    assert_eq!(1, old_files.len());
    let old_file = old_files[0];
    if cross_window {
        // This real SST crosses the new one-hour boundary. TWCS assigns it by
        // max_ts=3700 to window 7200, unlike Delete(b,3500) in window 3600.
        set_compaction_window(&engine, region_id, "1h").await;
    }

    let added = ColumnMetadata {
        column_id: 3,
        semantic_type: SemanticType::Tag,
        column_schema: DataColumnSchema::new("tag_1", ConcreteDataType::string_datatype(), true)
            .with_default_constraint(
                tag_default.map(|value| ColumnDefaultConstraint::Value(Value::from(value))),
            )
            .unwrap(),
    };
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: added.clone(),
                        location: Some(AddColumnLocation::First),
                    }],
                },
            }),
        )
        .await
        .unwrap();
    columns.push(column_metadata_to_column_schema(&added));
    let append_tag = |mut rows: Vec<api::v1::Row>| {
        for row in &mut rows {
            row.values.push(api::v1::Value {
                value_data: tag_default.map(|value| ValueData::StringValue(value.to_string())),
            });
        }
        Rows {
            schema: columns.clone(),
            rows,
        }
    };
    let deletes = ["b", "c"]
        .into_iter()
        .flat_map(|key| build_rows_for_key(key, target_ts, target_ts + 1, 0))
        .collect();
    engine
        .handle_request(
            region_id,
            RegionRequest::Delete(RegionDeleteRequest {
                rows: append_tag(deletes),
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    flush(&engine, region_id).await;
    for ts in target_ts + 10..target_ts + 25 {
        put_rows(
            &engine,
            region_id,
            append_tag(build_rows_for_key("c", ts, ts + 1, 0)),
        )
        .await;
        flush(&engine, region_id).await;
    }

    let region = engine.get_region(region_id).unwrap();
    let table_dir = region.table_dir().to_string();
    let version = region.version();
    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .collect::<Vec<_>>();
    assert_eq!(17, files.len());
    assert_eq!(vec![0, 3], version.metadata.primary_key);
    let new_ids = files
        .iter()
        .filter(|file| file.file_id() != old_file.file_id())
        .map(|file| file.file_id())
        .collect::<HashSet<_>>();
    for file in files
        .iter()
        .filter(|file| new_ids.contains(&file.file_id()))
    {
        assert!(old_file.meta_ref().primary_key_max < file.meta_ref().primary_key_min);
        assert!(file.time_range().1 < Timestamp::new_second(3600));
    }
    assert_eq!(
        cross_window,
        old_file.time_range().1 > Timestamp::new_second(3600)
    );

    let picked = preview_regular_compaction(&engine, region_id).await;
    assert_eq!(1, picked.outputs.len());
    let output = &picked.outputs[0];
    assert_eq!(
        new_ids,
        output.inputs.iter().map(|file| file.file_id()).collect()
    );
    let filter_deleted = output.filter_deleted;
    let before = sorted_scan_timestamps(&engine, region_id).await;
    assert_eq!(3015, before.len());
    assert!(!before.contains(&(target_ts as i64 * 1000)));

    compact(&engine, region_id).await;

    let after_version = region.version();
    let after_files = after_version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .collect::<Vec<_>>();
    assert_eq!(2, after_files.len());
    assert!(
        after_files
            .iter()
            .any(|file| file.file_id() == old_file.file_id())
    );
    let output_file = after_files
        .into_iter()
        .find(|file| file.file_id() != old_file.file_id())
        .unwrap();
    assert!(!new_ids.contains(&output_file.file_id()));
    let output_rows = output_file.meta_ref().num_rows;
    let output_deletes = count_sst_deletes(&engine, region_id, output_file).await;
    let after = sorted_scan_timestamps(&engine, region_id).await;

    let config = MitoConfig {
        default_flat_format: flat_format,
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let engine = env.reopen_engine(engine, config).await;
    crate::test_util::reopen_region(&engine, region_id, table_dir, false, HashMap::new()).await;
    let reopened = sorted_scan_timestamps(&engine, region_id).await;
    // Do not fail on filter_deleted before actually executing compaction/reopen:
    // the negative-control run must demonstrate data resurrection, not just a bad plan.
    assert!(
        !filter_deleted
            && output_rows == 17
            && output_deletes == 2
            && after == before
            && reopened == before,
        "cross-schema tombstone loss: flat_format={flat_format}, cross_window={cross_window}, default={tag_default:?}, selected={}, filter_deleted={filter_deleted}, output_rows={output_rows}, output_deletes={output_deletes}, before={}, after={}, reopened={}, resurrected_after={}, resurrected_reopen={}",
        new_ids.len(),
        before.len(),
        after.len(),
        reopened.len(),
        after.contains(&(target_ts as i64 * 1000)),
        reopened.contains(&(target_ts as i64 * 1000)),
    );
}

async fn count_sst_deletes(
    engine: &MitoEngine,
    region_id: RegionId,
    file: &crate::sst::file::FileHandle,
) -> usize {
    use api::v1::OpType;
    use datatypes::arrow::datatypes::UInt8Type;

    let region = engine.get_region(region_id).unwrap();
    let mut reader = region
        .access_layer
        .read_sst(file.clone())
        .build()
        .await
        .unwrap()
        .unwrap();
    let mut deletes = 0;
    while let Some(batch) = reader.next_record_batch().await.unwrap() {
        deletes += batch
            .column(batch.num_columns() - 1)
            .as_primitive::<UInt8Type>()
            .values()
            .iter()
            .filter(|op| **op == OpType::Delete as u8)
            .count();
    }
    deletes
}

async fn set_compaction_window(engine: &MitoEngine, region_id: RegionId, window: &str) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: SetRegionOptions {
                    options: vec![SetRegionOption::Twsc(
                        "compaction.twcs.time_window".into(),
                        window.into(),
                    )],
                },
            }),
        )
        .await
        .unwrap();
}

async fn sorted_scan_timestamps(engine: &MitoEngine, region_id: RegionId) -> Vec<i64> {
    let stream = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap()
        .scan()
        .await
        .unwrap();
    let mut timestamps = collect_stream_ts(stream).await;
    timestamps.sort_unstable();
    timestamps
}

async fn preview_regular_compaction(
    engine: &MitoEngine,
    region_id: RegionId,
) -> crate::compaction::picker::PickerOutput {
    use crate::compaction::compactor::{CompactionRegion, CompactionRegionBase};
    use crate::compaction::picker::new_picker;

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let picker = new_picker(
        &RegionCompactRequest::default().options,
        &version.options,
        None,
        None,
        false,
    );
    let compaction_region = CompactionRegion {
        base: CompactionRegionBase {
            region_id,
            region_options: version.options.clone(),
            engine_config: Arc::new(MitoConfig::default()),
            region_metadata: version.metadata.clone(),
            access_layer: region.access_layer.clone(),
            region_ctx: region.region_ctx.clone(),
            plugins: common_base::Plugins::new(),
        },
        cache_manager: engine.cache_manager(),
        current_version: version.into(),
        file_purger: None,
        ttl: None,
        remote_publication: None,
        max_parallelism: 1,
    };
    picker.pick(&compaction_region).await.unwrap().unwrap()
}

struct CompactionListenerGuard(Option<Arc<CompactionListener>>);

impl CompactionListenerGuard {
    fn new(listener: Arc<CompactionListener>) -> Self {
        Self(Some(listener))
    }

    fn release(mut self) {
        self.0.take().unwrap().wake();
    }
}

impl Drop for CompactionListenerGuard {
    fn drop(&mut self) {
        if let Some(listener) = self.0.take() {
            listener.wake();
        }
    }
}

/// Test gate that blocks selected compaction lifecycle phases for one region.
struct CompactionPlanningGate {
    region_id: RegionId,
    armed: AtomicBool,
    entered: Notify,
    cancel_requested: Notify,
    permits: Semaphore,
    merge_armed: AtomicBool,
    merge_entered: Notify,
    merge_permits: Semaphore,
    commit_armed: AtomicBool,
    commit_entered: Notify,
    commit_permits: Semaphore,
    pending_ddl_armed: AtomicBool,
    pending_ddl_entered: Notify,
    pending_ddl_permits: Semaphore,
    flush_completed: Notify,
}

/// Releases an armed [`CompactionPlanningGate`] when a test exits unexpectedly.
struct CompactionPlanningGateGuard {
    gate: Option<Arc<CompactionPlanningGate>>,
}

impl CompactionPlanningGateGuard {
    fn release(mut self) {
        self.gate.take().unwrap().release();
    }
}

impl Drop for CompactionPlanningGateGuard {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.release();
        }
    }
}

/// Releases an armed merge gate when a test exits unexpectedly.
struct CompactionMergeGateGuard {
    gate: Option<Arc<CompactionPlanningGate>>,
}

impl CompactionMergeGateGuard {
    fn release(mut self) {
        self.gate.take().unwrap().release_merge();
    }
}

impl Drop for CompactionMergeGateGuard {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.release_merge();
        }
    }
}

/// Releases an armed commit gate when a test exits unexpectedly.
struct CompactionCommitGateGuard {
    gate: Option<Arc<CompactionPlanningGate>>,
}

impl CompactionCommitGateGuard {
    fn release(mut self) {
        self.gate.take().unwrap().release_commit();
    }
}

impl Drop for CompactionCommitGateGuard {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.release_commit();
        }
    }
}

/// Releases an armed pending-DDL dispatch gate when a test exits unexpectedly.
struct CompactionPendingDdlGateGuard {
    gate: Option<Arc<CompactionPlanningGate>>,
}

impl CompactionPendingDdlGateGuard {
    fn release(mut self) {
        self.gate.take().unwrap().release_pending_ddl_dispatch();
    }
}

impl Drop for CompactionPendingDdlGateGuard {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.release_pending_ddl_dispatch();
        }
    }
}

impl CompactionPlanningGate {
    fn new(region_id: RegionId) -> Self {
        Self {
            region_id,
            armed: AtomicBool::new(false),
            entered: Notify::new(),
            cancel_requested: Notify::new(),
            permits: Semaphore::new(0),
            merge_armed: AtomicBool::new(false),
            merge_entered: Notify::new(),
            merge_permits: Semaphore::new(0),
            commit_armed: AtomicBool::new(false),
            commit_entered: Notify::new(),
            commit_permits: Semaphore::new(0),
            pending_ddl_armed: AtomicBool::new(false),
            pending_ddl_entered: Notify::new(),
            pending_ddl_permits: Semaphore::new(0),
            flush_completed: Notify::new(),
        }
    }

    fn arm(self: &Arc<Self>) -> CompactionPlanningGateGuard {
        self.armed.store(true, Ordering::Relaxed);
        CompactionPlanningGateGuard {
            gate: Some(self.clone()),
        }
    }

    async fn wait_until_entered(&self) {
        self.entered.notified().await;
    }

    async fn wait_until_cancel_requested(&self) {
        self.cancel_requested.notified().await;
    }

    fn arm_merge(self: &Arc<Self>) -> CompactionMergeGateGuard {
        self.merge_armed.store(true, Ordering::Relaxed);
        CompactionMergeGateGuard {
            gate: Some(self.clone()),
        }
    }

    async fn wait_until_merge_entered(&self) {
        self.merge_entered.notified().await;
    }

    fn arm_commit(self: &Arc<Self>) -> CompactionCommitGateGuard {
        self.commit_armed.store(true, Ordering::Relaxed);
        CompactionCommitGateGuard {
            gate: Some(self.clone()),
        }
    }

    async fn wait_until_commit_entered(&self) {
        self.commit_entered.notified().await;
    }

    fn arm_pending_ddl_dispatch(self: &Arc<Self>) -> CompactionPendingDdlGateGuard {
        self.pending_ddl_armed.store(true, Ordering::Relaxed);
        CompactionPendingDdlGateGuard {
            gate: Some(self.clone()),
        }
    }

    async fn wait_until_pending_ddl_dispatch(&self) {
        self.pending_ddl_entered.notified().await;
    }

    fn release(&self) {
        self.permits.add_permits(1);
    }

    fn release_merge(&self) {
        self.merge_permits.add_permits(1);
    }

    fn release_commit(&self) {
        self.commit_permits.add_permits(1);
    }

    fn release_pending_ddl_dispatch(&self) {
        self.pending_ddl_permits.add_permits(1);
    }
}

#[async_trait]
impl EventListener for CompactionPlanningGate {
    fn on_flush_success(&self, region_id: RegionId) {
        if region_id == self.region_id {
            self.flush_completed.notify_one();
        }
    }

    async fn on_compaction_pick_begin(&self, region_id: RegionId) {
        if region_id != self.region_id {
            return;
        }

        if !self.armed.swap(false, Ordering::Relaxed) {
            return;
        }

        self.entered.notify_one();
        self.permits.acquire().await.unwrap().forget();
    }

    async fn on_merge_ssts_finished(&self, region_id: RegionId) {
        if region_id != self.region_id || !self.merge_armed.swap(false, Ordering::Relaxed) {
            return;
        }

        self.merge_entered.notify_one();
        self.merge_permits.acquire().await.unwrap().forget();
    }

    async fn on_compaction_commit_begin(&self, region_id: RegionId) {
        if region_id != self.region_id || !self.commit_armed.swap(false, Ordering::Relaxed) {
            return;
        }

        self.commit_entered.notify_one();
        self.commit_permits.acquire().await.unwrap().forget();
    }

    async fn on_compaction_result_notified(&self, region_id: RegionId) {
        if region_id != self.region_id || !self.pending_ddl_armed.swap(false, Ordering::Relaxed) {
            return;
        }

        self.pending_ddl_entered.notify_one();
        self.pending_ddl_permits.acquire().await.unwrap().forget();
    }

    fn on_compaction_cancel_requested(&self, region_id: RegionId) {
        if region_id == self.region_id {
            self.cancel_requested.notify_one();
        }
    }
}

#[tokio::test]
async fn test_idle_region_accepts_ddl_after_create_and_reopen() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(45, 1);
    let create = CreateRequestBuilder::new().build();
    let table_dir = create.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    for reopen in [false, true] {
        if reopen {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Close(RegionCloseRequest::default()),
                )
                .await
                .unwrap();
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Open(RegionOpenRequest {
                        engine: String::new(),
                        table_dir: table_dir.clone(),
                        path_type: PathType::Bare,
                        options: Default::default(),
                        skip_wal_replay: false,
                        checkpoint: None,
                        requirements: Default::default(),
                    }),
                )
                .await
                .unwrap();
            engine
                .set_region_role(region_id, RegionRole::Leader)
                .unwrap();
        }
        for request in [
            RegionRequest::Compact(RegionCompactRequest::default()),
            RegionRequest::Truncate(RegionTruncateRequest::All),
            RegionRequest::Compact(RegionCompactRequest::default()),
        ] {
            tokio::time::timeout(
                Duration::from_secs(5),
                engine.handle_request(region_id, request),
            )
            .await
            .expect("idle registration must not stall DDL or the next compaction")
            .unwrap();
        }
    }
}

#[tokio::test]
async fn test_planning_followup_updates_schedule_time() {
    assert_automatic_followup_updates_schedule_time(0).await;
}

#[tokio::test]
async fn test_execution_followup_updates_schedule_time() {
    assert_automatic_followup_updates_schedule_time(4).await;
}

async fn assert_automatic_followup_updates_schedule_time(preexisting_flushes: usize) {
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(1, 1);
    let gate = Arc::new(CompactionPlanningGate::new(region_id));
    let interval = Duration::from_secs(60 * 60);
    let initial_time = 1_000;
    let time_provider = Arc::new(MockTimeProvider::new(initial_time));
    let engine = env
        .create_engine_with_time(
            MitoConfig {
                min_compaction_interval: interval,
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            time_provider.clone(),
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "automatic_followup_interval",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .build();
    let column_schemas = create
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    for offset in 0..preexisting_flushes {
        put_and_flush(
            &engine,
            region_id,
            &column_schemas,
            offset * 10..offset * 10 + 10,
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), gate.flush_completed.notified())
            .await
            .unwrap();
    }

    let first_schedule_time = initial_time + interval.as_millis() as i64;
    time_provider.set_now(first_schedule_time);
    let gate_guard = gate.arm();
    let first_start = preexisting_flushes * 10;
    put_and_flush(
        &engine,
        region_id,
        &column_schemas,
        first_start..first_start + 10,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_entered())
        .await
        .expect("initial automatic planning did not reach the gate");
    tokio::time::timeout(Duration::from_secs(5), gate.flush_completed.notified())
        .await
        .unwrap();

    let trigger_time = first_schedule_time + interval.as_millis() as i64;
    time_provider.set_now(trigger_time);
    put_and_flush(
        &engine,
        region_id,
        &column_schemas,
        first_start + 10..first_start + 20,
    )
    .await;
    // The flush reply precedes the worker's compaction trigger; wait for that trigger
    // before advancing the mock clock and releasing the picker.
    tokio::time::timeout(Duration::from_secs(5), gate.flush_completed.notified())
        .await
        .unwrap();
    let followup_schedule_time = trigger_time + 1;
    time_provider.set_now(followup_schedule_time);
    gate_guard.release();

    let region = engine.get_region(region_id).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while region.last_schedule_compaction_millis() != followup_schedule_time {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("automatic follow-up did not update its schedule time");
}

#[tokio::test]
async fn test_region_b_progresses_while_same_worker_region_a_is_picking() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let region_a = RegionId::new(1, 1);
    let region_b = RegionId::new(2, 1);
    let gate = Arc::new(CompactionPlanningGate::new(region_a));
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                min_compaction_interval: Duration::ZERO,
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            None,
        )
        .await;

    for (region_id, table_name) in [(region_a, "region_a"), (region_b, "region_b")] {
        env.get_schema_metadata_manager()
            .register_region_table_info(
                region_id.table_id(),
                table_name,
                "test_catalog",
                "test_schema",
                None,
                env.get_kv_backend(),
            )
            .await;
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(
                    CreateRequestBuilder::new()
                        .insert_option("compaction.type", "twcs")
                        .build(),
                ),
            )
            .await
            .unwrap();
    }

    let request = CreateRequestBuilder::new().build();
    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    let gate_guard = gate.arm();
    let engine_for_compaction = engine.clone();
    let region_a_compaction = tokio::spawn(async move {
        engine_for_compaction
            .handle_request(
                region_a,
                RegionRequest::Compact(RegionCompactRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_entered())
        .await
        .expect("region A planning did not reach the gate");

    let engine_for_region_b = engine.clone();
    let mut region_b_work = tokio::spawn(async move {
        put_and_flush(&engine_for_region_b, region_b, &column_schemas, 0..10).await;
    });
    tokio::time::timeout(Duration::from_secs(5), &mut region_b_work)
        .await
        .expect("region B was blocked by region A compaction planning")
        .expect("region B work task panicked");
    gate_guard.release();
    tokio::time::timeout(Duration::from_secs(5), region_a_compaction)
        .await
        .expect("region A compaction task did not finish after gate release")
        .expect("region A compaction task panicked")
        .expect("region A compaction failed");
}

#[tokio::test]
async fn test_picking_close_reopen_ignores_old_plan() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(3, 1);
    let gate = Arc::new(CompactionPlanningGate::new(region_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            None,
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "close_reopen",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .build();
    let table_dir = create.table_dir.clone();
    let options = create.options.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    let gate_guard = gate.arm();
    let compact_engine = engine.clone();
    let compact_task = tokio::spawn(async move {
        compact_engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_entered())
        .await
        .expect("planning did not reach the gate");

    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    let compact_err = tokio::time::timeout(Duration::from_secs(5), compact_task)
        .await
        .expect("closed region compaction waiter was not released")
        .expect("closed region compaction task panicked")
        .unwrap_err();
    assert_eq!(compact_err.status_code(), StatusCode::Cancelled);
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options,
                skip_wal_replay: false,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();
    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();

    gate_guard.release();
    tokio::time::timeout(Duration::from_secs(5), compact(&engine, region_id))
        .await
        .expect("replacement compaction was blocked by the stale plan");
    assert!(engine.is_region_exists(region_id));
}

#[tokio::test]
async fn test_enter_staging_waits_for_picking_logical_cancellation_ack() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(4, 1);
    let gate = Arc::new(CompactionPlanningGate::new(region_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            None,
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "enter_staging",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(
                CreateRequestBuilder::new()
                    .insert_option("compaction.type", "twcs")
                    .build(),
            ),
        )
        .await
        .unwrap();

    let gate_guard = gate.arm();
    let compact_engine = engine.clone();
    let compact_task = tokio::spawn(async move {
        compact_engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_entered())
        .await
        .expect("planning did not reach the gate");
    let staging_engine = engine.clone();
    let staging_task = tokio::spawn(async move {
        staging_engine
            .handle_request(
                region_id,
                RegionRequest::EnterStaging(EnterStagingRequest {
                    partition_directive: StagingPartitionDirective::RejectAllWrites,
                }),
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_cancel_requested())
        .await
        .expect("enter-staging did not request picking cancellation");
    assert!(!compact_task.is_finished());
    assert!(!staging_task.is_finished());

    // Moving EnterStaging into the compaction scheduler must keep import admission sealed.
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        engine.edit_region(
            region_id,
            crate::manifest::action::RegionEdit {
                files_to_add: vec![
                    crate::sst::file::FileMeta {
                        region_id,
                        file_id: store_api::storage::FileId::random(),
                        ..Default::default()
                    }
                    .into(),
                ],
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code());

    gate_guard.release();
    let compact_err = tokio::time::timeout(Duration::from_secs(5), compact_task)
        .await
        .expect("cancelled compaction waiter was not released")
        .expect("cancelled compaction task panicked")
        .unwrap_err();
    assert_eq!(compact_err.status_code(), StatusCode::Cancelled);
    tokio::time::timeout(Duration::from_secs(5), staging_task)
        .await
        .expect("enter-staging did not finish after cancellation acknowledgment")
        .expect("enter-staging task panicked")
        .expect("enter-staging request failed");
    assert!(engine.get_region(region_id).unwrap().is_staging());
}

#[tokio::test]
async fn test_truncate_waits_for_non_cancellable_compaction_commit() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(10, 1);
    let gate = Arc::new(CompactionPlanningGate::new(region_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                min_compaction_interval: Duration::from_secs(60 * 60),
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            None,
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "truncate_during_compaction_commit",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "4")
        .build();
    let column_schemas = create
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    put_and_flush(&engine, region_id, &column_schemas, 30..40).await;

    let commit_guard = gate.arm_commit();
    let compact_engine = engine.clone();
    let compact_task = tokio::spawn(async move {
        compact_engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_commit_entered())
        .await
        .expect("compaction did not reach the non-cancellable commit gate");

    let truncate_engine = engine.clone();
    let mut truncate_task = tokio::spawn(async move {
        truncate_engine
            .handle_request(
                region_id,
                RegionRequest::Truncate(RegionTruncateRequest::ByTimeRanges {
                    time_ranges: vec![(
                        Timestamp::new_millisecond(0),
                        Timestamp::new_millisecond(39_000),
                    )],
                }),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            biased;
            result = &mut truncate_task => {
                panic!("truncate completed before compaction terminal completion: {result:?}");
            }
            () = gate.wait_until_cancel_requested() => {}
        }
    })
    .await
    .expect("truncate was not queued behind non-cancellable compaction");
    assert!(!truncate_task.is_finished());

    let pending_ddl_guard = gate.arm_pending_ddl_dispatch();
    commit_guard.release();
    tokio::time::timeout(
        Duration::from_secs(5),
        gate.wait_until_pending_ddl_dispatch(),
    )
    .await
    .expect("compaction terminal result did not reach pending truncate dispatch");
    tokio::time::timeout(Duration::from_secs(5), compact_task)
        .await
        .expect("compaction waiter was not released at terminal completion")
        .expect("compaction task panicked")
        .expect("compaction failed");
    assert!(!truncate_task.is_finished());

    pending_ddl_guard.release();
    tokio::time::timeout(Duration::from_secs(5), truncate_task)
        .await
        .expect("queued truncate did not finish after compaction completion")
        .expect("truncate task panicked")
        .expect("queued truncate failed");

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert!(
        collect_stream_ts(scanner.scan().await.unwrap())
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn test_worker_shutdown_fails_picking_waiter() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(5, 1);
    let gate = Arc::new(CompactionPlanningGate::new(region_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            None,
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "worker_shutdown",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(
                CreateRequestBuilder::new()
                    .insert_option("compaction.type", "twcs")
                    .build(),
            ),
        )
        .await
        .unwrap();

    let gate_guard = gate.arm();
    let compact_engine = engine.clone();
    let compact_task = tokio::spawn(async move {
        compact_engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_entered())
        .await
        .expect("planning did not reach the gate");

    tokio::time::timeout(Duration::from_secs(5), engine.stop())
        .await
        .expect("worker shutdown blocked on picking")
        .unwrap();
    let compact_err = tokio::time::timeout(Duration::from_secs(5), compact_task)
        .await
        .expect("worker shutdown did not release the compaction waiter")
        .expect("compaction task panicked during worker shutdown")
        .unwrap_err();
    assert_eq!(compact_err.status_code(), StatusCode::Cancelled);
    gate_guard.release();
}

#[tokio::test]
async fn test_compaction_region() {
    for (engine_parallelism, table_parallelism) in [
        (1, None),
        (4, None),
        (1, Some(4)),
        (4, Some(1)),
        (1, Some(usize::MAX)),
    ] {
        test_compaction_region_with_format(false, engine_parallelism, table_parallelism).await;
        test_compaction_region_with_format(true, engine_parallelism, table_parallelism).await;
    }
}

async fn test_compaction_region_with_format(
    flat_format: bool,
    output_parallelism: usize,
    table_parallelism: Option<usize>,
) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            experimental_compaction_output_parallelism: output_parallelism,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let mut builder = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("experimental_sst_float_field_encoding", "byte_stream_split");
    if let Some(parallelism) = table_parallelism {
        builder = builder.insert_option(
            "compaction.experimental_output_parallelism",
            &parallelism.to_string(),
        );
    }
    let request = builder.build();

    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // Flush 5 SSTs for compaction.
    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    delete_and_flush(&engine, region_id, &column_schemas, 15..30).await;
    put_and_flush(&engine, region_id, &column_schemas, 15..25).await;

    compact(&engine, region_id).await;

    let region = engine.get_region(region_id).unwrap();
    let file = region.version().ssts.levels()[1]
        .files
        .values()
        .next()
        .expect("compaction output SST")
        .clone();
    let reader = region
        .access_layer
        .read_sst(file)
        .build()
        .await
        .unwrap()
        .expect("compaction output SST reader");
    assert!(
        reader
            .parquet_metadata()
            .row_groups()
            .iter()
            .flat_map(|row_group| row_group.columns())
            .any(|column| {
                column.column_path().string() == "field_0"
                    && column.column_type() == PhysicalType::DOUBLE
                    && column
                        .encodings()
                        .any(|encoding| encoding == Encoding::BYTE_STREAM_SPLIT)
            })
    );

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    // Input:
    // [0..9]
    //       [10...19]
    //                [20....29]
    //          -[15.........29]- (delete)
    //           [15.....24]
    // Count-first compaction consumes the first 4 SSTs as soon as the trigger is reached.
    // The manual compaction then merges the compacted output with the final flush.
    assert_eq!(
        1,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );
    let stream = scanner.scan().await.unwrap();

    let vec = collect_stream_ts(stream).await;
    assert_eq!((0..25).map(|v| v * 1000).collect::<Vec<_>>(), vec);
}

#[tokio::test]
async fn test_infer_compaction_time_window() {
    test_infer_compaction_time_window_with_format(false).await;
    test_infer_compaction_time_window_with_format(true).await;
}

async fn test_infer_compaction_time_window_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .build();

    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // time window should be absent
    assert!(
        engine
            .get_region(region_id)
            .unwrap()
            .version_control
            .current()
            .version
            .compaction_time_window
            .is_none()
    );

    put_and_flush(&engine, region_id, &column_schemas, 1..2).await;
    put_and_flush(&engine, region_id, &column_schemas, 2..3).await;
    put_and_flush(&engine, region_id, &column_schemas, 3..4).await;
    put_and_flush(&engine, region_id, &column_schemas, 4..5).await;

    compact(&engine, region_id).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        1,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );

    assert_eq!(
        Duration::from_secs(3600),
        engine
            .get_region(region_id)
            .unwrap()
            .version_control
            .current()
            .version
            .compaction_time_window
            .unwrap()
    );

    // write two rows to trigger another flush.
    // note: this two rows still use the original part_duration (1day by default), so they are written
    // to the same time partition and flushed to one file.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows_for_key("a", 3601, 3602, 0),
        },
    )
    .await;
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows_for_key("a", 7201, 7202, 0),
        },
    )
    .await;
    // this flush should update part_duration in TimePartitions.
    flush(&engine, region_id).await;
    compact(&engine, region_id).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        2,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );

    // These data should use new part_duration in TimePartitions and get written to two different
    // time partitions so we end up with 4 ssts.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows_for_key("a", 3601, 3602, 0),
        },
    )
    .await;
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows_for_key("a", 7201, 7202, 0),
        },
    )
    .await;
    flush(&engine, region_id).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        4,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );
}

#[tokio::test]
async fn test_compaction_overlapping_files() {
    test_compaction_overlapping_files_with_format(false).await;
    test_compaction_overlapping_files_with_format(true).await;
}

async fn test_compaction_overlapping_files_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .build();

    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // Flush 5 SSTs for compaction.
    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    delete_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    delete_and_flush(&engine, region_id, &column_schemas, 30..40).await;

    compact(&engine, region_id).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        1,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );
    let stream = scanner.scan().await.unwrap();

    let vec = collect_stream_ts(stream).await;
    assert_eq!(
        vec,
        (0..=9)
            .map(|v| v * 1000)
            .chain((20..=29).map(|v| v * 1000))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn test_compaction_region_with_overlapping() {
    test_compaction_region_with_overlapping_with_format(false).await;
    test_compaction_region_with_overlapping_with_format(true).await;
}

async fn test_compaction_region_with_overlapping_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);

    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();

    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // Flush 4 SSTs for compaction.
    put_and_flush(&engine, region_id, &column_schemas, 0..1200).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 0..2400).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 3600..10800).await; // window 10800
    delete_and_flush(&engine, region_id, &column_schemas, 0..3600).await; // window 3600

    compact(&engine, region_id).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    let stream = scanner.scan().await.unwrap();
    let vec = collect_stream_ts(stream).await;
    assert_eq!((3600..10800).map(|i| { i * 1000 }).collect::<Vec<_>>(), vec);
}

#[tokio::test]
async fn test_compaction_region_with_overlapping_delete_all() {
    test_compaction_region_with_overlapping_delete_all_with_format(false).await;
    test_compaction_region_with_overlapping_delete_all_with_format(true).await;
}

async fn test_compaction_region_with_overlapping_delete_all_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);

    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();

    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // Flush 4 SSTs for compaction.
    put_and_flush(&engine, region_id, &column_schemas, 0..1200).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 1200..2400).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 2400..3600).await; // window 3600
    delete_and_flush(&engine, region_id, &column_schemas, 0..10800).await; // window 10800
    tokio::time::sleep(Duration::from_millis(2)).await;
    compact(&engine, region_id).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        2,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );
    let stream = scanner.scan().await.unwrap();
    let vec = collect_stream_ts(stream).await;
    assert!(vec.is_empty());
}

#[tokio::test]
async fn test_compaction_input_limit_keeps_rows_deleted() {
    test_compaction_input_limit_keeps_rows_deleted_with_format(false).await;
    test_compaction_input_limit_keeps_rows_deleted_with_format(true).await;
}

/// Creates a region that only compacts when asked, so that a test can build an exact file
/// layout with `put_and_flush` and `delete_and_flush`.
async fn env_for_manual_compaction(
    env: &mut TestEnv,
    region_id: RegionId,
    flat_format: bool,
) -> (MitoEngine, Vec<ColumnSchema>) {
    env_for_manual_compaction_with_window(env, region_id, flat_format, "1h").await
}

async fn env_for_manual_compaction_with_window(
    env: &mut TestEnv,
    region_id: RegionId,
    flat_format: bool,
    time_window: &str,
) -> (MitoEngine, Vec<ColumnSchema>) {
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;

    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", time_window)
        .build();
    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    (engine, column_schemas)
}

/// The picker caps a compaction at 16 input files and drops the largest file groups to get
/// there. A deletion marker among the picked files must not be filtered out while the file
/// holding the rows it masks stays behind, otherwise those rows become visible again.
async fn test_compaction_input_limit_keeps_rows_deleted_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(1, 1);
    let (engine, column_schemas) =
        env_for_manual_compaction(&mut env, region_id, flat_format).await;

    // One large file spanning the whole time window.
    put_and_flush(&engine, region_id, &column_schemas, 0..3000).await;
    // Deletes 6 rows of that file. The markers land in a tiny file that overlaps it.
    delete_and_flush(&engine, region_id, &column_schemas, 10..16).await;
    // 15 more tiny files that overlap the large one but not each other, so the window holds
    // 17 file groups forming 2 runs.
    for i in 2..17 {
        put_and_flush(&engine, region_id, &column_schemas, i * 10..i * 10 + 6).await;
    }

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        17,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );

    compact(&engine, region_id).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    // The 16 tiny files are merged into one; the large file exceeds the input file num limit
    // and is left behind.
    assert_eq!(
        2,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );
    let stream = scanner.scan().await.unwrap();
    let vec = collect_stream_ts(stream).await;
    assert!(
        !(10..16).any(|ts| vec.contains(&(ts * 1000))),
        "deleted rows are visible again after compaction"
    );
    assert_eq!(2994, vec.len());
}

#[tokio::test]
async fn test_compaction_of_part_of_a_run_keeps_rows_deleted() {
    test_compaction_of_part_of_a_run_keeps_rows_deleted_with_format(false).await;
    test_compaction_of_part_of_a_run_keeps_rows_deleted_with_format(true).await;
}

/// A run is supposed to hold no overlapping files, which is what lets `merge_seq_files`
/// compact part of a run and still filter deleted rows. Run detection compares time ranges
/// exclusively though, so a file covering a single timestamp lands in the same run as the
/// file it deletes rows from. The rows must stay deleted when only one of the two is picked.
async fn test_compaction_of_part_of_a_run_keeps_rows_deleted_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(1, 1);
    let (engine, column_schemas) =
        env_for_manual_compaction(&mut env, region_id, flat_format).await;

    // One large file spanning the whole time window.
    put_and_flush(&engine, region_id, &column_schemas, 0..3000).await;
    // Deletes a single row of that file, so the marker lands in a file covering one timestamp.
    delete_and_flush(&engine, region_id, &column_schemas, 1..2).await;
    // 31 more single row files, each holding another key at its own timestamp.
    for ts in 1..32 {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: build_rows_for_key("b", ts * 10, ts * 10 + 1, 0),
        };
        put_rows(&engine, region_id, rows).await;
        flush(&engine, region_id).await;
    }

    compact(&engine, region_id).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    let stream = scanner.scan().await.unwrap();
    let vec = collect_stream_ts(stream).await;
    assert!(
        !vec.contains(&1000),
        "deleted row is visible again after compaction"
    );
    assert_eq!(3030, vec.len());
}

// For issue https://github.com/GreptimeTeam/greptimedb/issues/3633
#[tokio::test]
async fn test_readonly_during_compaction() {
    test_readonly_during_compaction_with_format(false).await;
    test_readonly_during_compaction_with_format(true).await;
}

async fn test_readonly_during_compaction_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let listener = Arc::new(CompactionListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                default_flat_format: flat_format,
                // Ensure there is only one background worker for purge task.
                max_background_purges: 1,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "4")
        .build();

    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let listener_guard = CompactionListenerGuard::new(listener.clone());
    // Flush 4 balanced SSTs for compaction.
    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 5..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 5..20).await;

    // Waits until the engine receives compaction finished request.
    listener.wait_handle_finished().await;

    // Converts region to follower.
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    // Wakes up the listener.
    listener_guard.release();

    let notify = Arc::new(Notify::new());
    // We already sets max background purges to 1, so we can submit a task to the
    // purge scheduler to ensure all purge tasks are finished.
    let job_notify = notify.clone();
    engine
        .purge_scheduler()
        .schedule(Box::pin(async move {
            job_notify.notify_one();
        }))
        .unwrap();
    notify.notified().await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        4,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );
    let stream = scanner.scan().await.unwrap();

    let vec = collect_stream_ts(stream).await;
    assert_eq!((0..20).map(|v| v * 1000).collect::<Vec<_>>(), vec);
}

#[tokio::test]
async fn test_local_compaction_cancellation_notifies_before_pending_ddl_dispatch() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(2049, 1);
    let gate = Arc::new(CompactionPlanningGate::new(region_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                max_background_purges: 1,
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            None,
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "4")
        .build();
    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let merge_guard = gate.arm_merge();
    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 5..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 5..20).await;

    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_merge_entered())
        .await
        .expect("local compaction did not reach its cancellable merge gate");

    let pending_ddl_guard = gate.arm_pending_ddl_dispatch();
    let staging_engine = engine.clone();
    let mut staging_task = tokio::spawn(async move {
        staging_engine
            .handle_request(
                region_id,
                RegionRequest::EnterStaging(EnterStagingRequest {
                    partition_directive: StagingPartitionDirective::RejectAllWrites,
                }),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_until_cancel_requested())
        .await
        .expect("enter-staging did not request local compaction cancellation");
    assert!(!staging_task.is_finished());

    merge_guard.release();
    tokio::time::timeout(
        Duration::from_secs(5),
        gate.wait_until_pending_ddl_dispatch(),
    )
    .await
    .expect("cancelled compaction did not notify before pending DDL dispatch");
    assert!(!staging_task.is_finished());

    pending_ddl_guard.release();
    tokio::time::timeout(Duration::from_secs(5), &mut staging_task)
        .await
        .expect("enter-staging did not finish after cancellation notification")
        .expect("enter-staging task panicked")
        .expect("enter-staging request failed");
    assert!(engine.get_region(region_id).unwrap().is_staging());
}

#[tokio::test]
async fn test_compaction_update_time_window() {
    test_compaction_update_time_window_with_format(false).await;
    test_compaction_update_time_window_with_format(true).await;
}

async fn test_compaction_update_time_window_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);

    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .build();

    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // Flush 3 SSTs for compaction.
    put_and_flush(&engine, region_id, &column_schemas, 0..900).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 900..1800).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 1800..2700).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 2700..3600).await; // window 3600

    compact(&engine, region_id).await;
    assert_eq!(
        engine
            .get_region(region_id)
            .unwrap()
            .version_control
            .current()
            .version
            .compaction_time_window,
        Some(Duration::from_secs(3600))
    );
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(0, scanner.num_memtables());
    // We keep all 3 files because no enough file to merge
    assert_eq!(
        1,
        scanner.num_files(),
        "unexpected files: {:?}",
        scanner.file_ids()
    );

    // Flush a new SST and the time window is applied.
    put_and_flush(&engine, region_id, &column_schemas, 0..1200).await; // window 3600

    // Puts window 7200.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 3600, 4000, 0),
    };
    put_rows(&engine, region_id, rows).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(1, scanner.num_memtables());
    let stream = scanner.scan().await.unwrap();
    let vec = collect_stream_ts(stream).await;
    assert_eq!((0..4000).map(|v| v * 1000).collect::<Vec<_>>(), vec);

    // Puts window 3600.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 2400, 3600, 0),
    };
    put_rows(&engine, region_id, rows).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(2, scanner.num_memtables());
    let stream = scanner.scan().await.unwrap();
    let vec = collect_stream_ts(stream).await;
    assert_eq!((0..4000).map(|v| v * 1000).collect::<Vec<_>>(), vec);
}

#[tokio::test]
async fn test_change_region_compaction_window() {
    test_change_region_compaction_window_with_format(false).await;
    test_change_region_compaction_window_with_format(true).await;
}

async fn test_change_region_compaction_window_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);

    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .build();
    let table_dir = request.table_dir.clone();
    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // Flush 2 SSTs for compaction.
    put_and_flush(&engine, region_id, &column_schemas, 0..600).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 600..1200).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 1200..1800).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 1800..2400).await; // window 3600

    compact(&engine, region_id).await;

    // Put window 7200
    put_and_flush(&engine, region_id, &column_schemas, 4000..5000).await;

    // Check compaction window.
    let region = engine.get_region(region_id).unwrap();
    {
        let version = region.version();
        assert_eq!(
            Some(Duration::from_secs(3600)),
            version.compaction_time_window,
        );
        assert!(version.options.compaction.time_window().is_none());
    }

    // Change compaction window.
    let request = RegionRequest::Alter(RegionAlterRequest {
        kind: SetRegionOptions {
            options: vec![SetRegionOption::Twsc(
                "compaction.twcs.time_window".to_string(),
                "2h".to_string(),
            )],
        },
    });
    engine.handle_request(region_id, request).await.unwrap();
    assert_eq!(
        engine
            .get_region(region_id)
            .unwrap()
            .version_control
            .current()
            .version
            .options
            .compaction
            .time_window(),
        Some(Duration::from_secs(7200))
    );

    put_and_flush(&engine, region_id, &column_schemas, 5000..5100).await;
    put_and_flush(&engine, region_id, &column_schemas, 5100..5200).await;
    put_and_flush(&engine, region_id, &column_schemas, 5200..5300).await;

    // Compaction again. It should compacts window 3600 and 7200
    // into 7200.
    compact(&engine, region_id).await;
    // Check compaction window.
    {
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        assert_eq!(
            Some(Duration::from_secs(7200)),
            version.compaction_time_window,
        );
        assert_eq!(
            Some(Duration::from_secs(7200)),
            version.options.compaction.time_window()
        );
    }

    // Reopen region.
    let engine = env
        .reopen_engine(
            engine,
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
        )
        .await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options: Default::default(),
                skip_wal_replay: false,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();
    // Check compaction window.
    {
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        // We open the region without options, so the time window should be None.
        assert!(version.options.compaction.time_window().is_none());
        assert_eq!(
            Some(Duration::from_secs(7200)),
            version.compaction_time_window,
        );
    }
}

#[tokio::test]
async fn test_open_overwrite_compaction_window() {
    test_open_overwrite_compaction_window_with_format(false).await;
    test_open_overwrite_compaction_window_with_format(true).await;
}

async fn test_open_overwrite_compaction_window_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);

    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .build();
    let table_dir = request.table_dir.clone();
    let column_schemas = request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // Flush 2 SSTs for compaction.
    put_and_flush(&engine, region_id, &column_schemas, 0..600).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 600..1200).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 1200..1800).await; // window 3600
    put_and_flush(&engine, region_id, &column_schemas, 1800..2400).await; // window 3600

    compact(&engine, region_id).await;

    // Check compaction window.
    {
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        assert_eq!(
            Some(Duration::from_secs(3600)),
            version.compaction_time_window,
        );
        assert!(version.options.compaction.time_window().is_none());
    }

    // Reopen region.
    let options = HashMap::from([
        ("compaction.type".to_string(), "twcs".to_string()),
        ("compaction.twcs.time_window".to_string(), "2h".to_string()),
    ]);
    let engine = env
        .reopen_engine(
            engine,
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
        )
        .await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options,
                skip_wal_replay: false,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();
    // Check compaction window.
    {
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        assert_eq!(
            Some(Duration::from_secs(7200)),
            version.compaction_time_window,
        );
        assert_eq!(
            Some(Duration::from_secs(7200)),
            version.options.compaction.time_window()
        );
    }
}

async fn receive_region_event(rx: &mut tokio::sync::mpsc::UnboundedReceiver<RegionId>) -> RegionId {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for worker progress")
        .expect("worker event channel closed")
}

/// Holds admitted automatic units before I/O while observing real worker progress.
struct AutomaticBatchGate {
    starts: tokio::sync::mpsc::UnboundedSender<RegionId>,
    flushes: tokio::sync::mpsc::UnboundedSender<RegionId>,
    picks: std::sync::Mutex<HashMap<RegionId, usize>>,
    resume: Semaphore,
}

#[async_trait]
impl EventListener for AutomaticBatchGate {
    async fn on_compaction_pick_begin(&self, region_id: RegionId) {
        *self.picks.lock().unwrap().entry(region_id).or_default() += 1;
    }

    async fn on_compaction_unit_merge_begin(&self, region_id: RegionId, _: u64) {
        let _ = self.starts.send(region_id);
        self.resume.acquire().await.unwrap().forget();
    }

    fn on_flush_success(&self, region_id: RegionId) {
        let _ = self.flushes.send(region_id);
    }
}

struct AutomaticBatchGuard(Arc<AutomaticBatchGate>);

impl Drop for AutomaticBatchGuard {
    fn drop(&mut self) {
        self.0.resume.add_permits(100);
    }
}

#[rstest::rstest]
#[case::single_region(1)]
#[case::different_workers(2)]
#[tokio::test]
async fn test_automatic_units_share_engine_capacity_and_wait_for_batch_exit(
    #[case] region_count: u32,
) {
    let (starts, mut started) = tokio::sync::mpsc::unbounded_channel();
    let (flushes, mut flushed) = tokio::sync::mpsc::unbounded_channel();
    let gate = Arc::new(AutomaticBatchGate {
        starts,
        flushes,
        picks: Default::default(),
        resume: Semaphore::new(0),
    });
    let guard = AutomaticBatchGuard(gate.clone());
    let time = Arc::new(MockTimeProvider::new(1000));
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with_time(
            MitoConfig {
                num_workers: 2,
                max_background_compactions: 4,
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            time.clone(),
        )
        .await;
    let regions: Vec<_> = (0..region_count)
        .map(|n| RegionId::new(60 + n, 1))
        .collect();
    let mut schemas = HashMap::new();
    for &region_id in &regions {
        env.get_schema_metadata_manager()
            .register_region_table_info(
                region_id.table_id(),
                "automatic_batch",
                "test_catalog",
                "test_schema",
                None,
                env.get_kv_backend(),
            )
            .await;
        let create = CreateRequestBuilder::new()
            .insert_option("compaction.type", "twcs")
            .insert_option("compaction.twcs.time_window", "1h")
            .insert_option("compaction.twcs.trigger_file_num", "4")
            .insert_option("compaction.twcs.inactive_window_trigger_file_num", "4")
            .build();
        let columns = crate::test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        for window in 0..4 {
            for _ in 0..4 {
                put_and_flush(
                    &engine,
                    region_id,
                    &columns,
                    window * 3600..window * 3600 + 2,
                )
                .await;
                assert_eq!(region_id, receive_region_event(&mut flushed).await);
            }
        }
        schemas.insert(region_id, columns);
    }
    time.set_now(3_601_000);
    // The first region can occupy all four slots, rather than remaining at P=1.
    let first = regions[0];
    put_and_flush(&engine, first, &schemas[&first], 0..2).await;
    for _ in 0..4 {
        assert_eq!(first, receive_region_event(&mut started).await);
    }
    assert_eq!(first, receive_region_event(&mut flushed).await);
    if region_count == 2 {
        let second = regions[1];
        put_and_flush(&engine, second, &schemas[&second], 0..2).await;
        assert_eq!(second, receive_region_event(&mut flushed).await);
    }
    // New flushes add a fifth window, but must not repick while this batch is blocked.
    for _ in 0..4 {
        put_and_flush(&engine, first, &schemas[&first], 4 * 3600..4 * 3600 + 2).await;
        assert_eq!(first, receive_region_event(&mut flushed).await);
    }
    assert_eq!(1, gate.picks.lock().unwrap()[&first]);
    assert!(started.try_recv().is_err());
    // One exit is insufficient to repick the first region. A different worker can
    // use the returned slot; if it had its own pool it would already have started.
    gate.resume.add_permits(1);
    if region_count == 2 {
        assert_eq!(regions[1], receive_region_event(&mut started).await);
        assert!(started.try_recv().is_err());
        assert_eq!(1, gate.picks.lock().unwrap()[&first]);
    }
    drop(guard);
    let mut followup_starts = HashMap::new();
    for _ in 0..(1 + (region_count - 1) * 3) {
        *followup_starts
            .entry(receive_region_event(&mut started).await)
            .or_insert(0) += 1;
    }
    assert_eq!(Some(&1), followup_starts.get(&first));
    if region_count == 2 {
        assert_eq!(Some(&3), followup_starts.get(&regions[1]));
    }
    assert!(gate.picks.lock().unwrap()[&first] >= 2);
    // Manual waiters join after the automatic cycle. Completion checks actual
    // manifest publication and the queued fifth-window follow-up, not just starts.
    for &region_id in &regions {
        tokio::time::timeout(
            Duration::from_secs(10),
            engine.handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest::default()),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let region = engine.get_region(region_id).unwrap();
        assert!(region.version().ssts.levels()[0].files.is_empty());
        let stream = engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap();
        let rows = RecordBatches::try_collect(stream).await.unwrap();
        assert_eq!(
            if region_id == first { 10 } else { 8 },
            rows.iter().map(|b| b.num_rows()).sum::<usize>()
        );
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_scanner_time_range_fingerprints() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = crate::test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let scanner = async || {
        engine
            .handle_query(region_id, ScanRequest::default())
            .await
            .unwrap()
    };
    let bounds = |slices: &[(i64, i64)]| -> Vec<_> {
        slices
            .iter()
            .map(|&(start, end)| (Timestamp::new_second(start), Timestamp::new_second(end)))
            .collect()
    };
    let rows = |scanner: &store_api::region_engine::RegionScannerRef, start: i64, end: i64| {
        scanner
            .time_range_fingerprints(&bounds(&[(start, end)]))
            .pop()
            .unwrap()
    };
    let fp = |scanner: &store_api::region_engine::RegionScannerRef, start: i64, end: i64| match rows(
        scanner, start, end,
    ) {
        TimeRangeRows::Fingerprint(fingerprint) => Some(fingerprint),
        _ => None,
    };
    let put = |start: usize, end: usize| {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: column_schemas.clone(),
                rows: crate::test_util::build_rows(start, end),
            },
        )
    };

    put(0, 10).await;
    // Unflushed rows make their range unfingerprintable; other ranges are not affected.
    let s = scanner().await;
    assert_eq!(TimeRangeRows::Unknown, rows(&s, 0, 10));
    assert_eq!(TimeRangeRows::Empty, rows(&s, 20, 30));

    crate::test_util::flush_region(&engine, region_id, None).await;
    let before_late_write = scanner().await;
    let flushed = fp(&before_late_write, 0, 10).unwrap();
    assert_eq!(TimeRangeRows::Empty, rows(&before_late_write, 20, 30));

    // Regrouping the ranges keeps the rows the scan reads; a subset of them does not,
    // although the files stay the same.
    let mut prepared = scanner().await;
    let ranges = prepared.properties().partitions[0].clone();
    prepared
        .prepare(PrepareRequest::default().with_ranges(vec![vec![], ranges]))
        .unwrap();
    assert_eq!(Some(flushed.clone()), fp(&prepared, 0, 10));
    prepared
        .prepare(PrepareRequest::default().with_ranges(vec![vec![]]))
        .unwrap();
    assert_eq!(TimeRangeRows::Unknown, rows(&prepared, 0, 10));

    let snapshot = engine
        .handle_query(
            region_id,
            ScanRequest {
                snapshot_on_scan: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(TimeRangeRows::Unknown, rows(&snapshot, 0, 10));

    // A late write into the flushed range, then flushed.
    put(5, 6).await;
    assert_eq!(TimeRangeRows::Unknown, rows(&scanner().await, 0, 10));
    crate::test_util::flush_region(&engine, region_id, None).await;
    let s = scanner().await;
    let rewritten = fp(&s, 0, 10).unwrap();
    assert_ne!(flushed, rewritten);
    assert_eq!(TimeRangeRows::Empty, rows(&s, 20, 30));
    // A scanner keeps describing the files it was built on.
    assert_eq!(Some(flushed), fp(&before_late_write, 0, 10));

    // Compaction rewrites the rows into new files.
    compact(&engine, region_id).await;
    let compacted = fp(&scanner().await, 0, 10);
    assert!(compacted.is_some());
    assert_ne!(Some(rewritten), compacted);

    // A sequential scan merges the memtable range [8, 11] with the file range [0, 9] and
    // reads the live memtable up to the merged bounds, so [0, 5) is not fingerprintable
    // although the memtable does not overlap it.
    put(8, 12).await;
    let s = scanner().await;
    assert_eq!(TimeRangeRows::Unknown, rows(&s, 0, 5));
    assert_eq!(TimeRangeRows::Empty, rows(&s, 20, 30));

    // The last row of series "5" moves out of [0, 10) when a newer row is flushed into a
    // file outside it, while the files overlapping [0, 10) stay the same.
    crate::test_util::flush_region(&engine, region_id, None).await;
    let before = fp(&scanner().await, 0, 10);
    assert!(before.is_some());
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: crate::test_util::build_rows_for_key("5", 30, 31, 0),
        },
    )
    .await;
    crate::test_util::flush_region(&engine, region_id, None).await;
    let last_row = engine
        .handle_query(
            region_id,
            ScanRequest {
                series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(before, fp(&scanner().await, 0, 10));
    assert_eq!(TimeRangeRows::Unknown, rows(&last_row, 0, 10));

    // One call matches each source to every slice it overlaps, as separate calls do. A
    // memtable makes only the slices its range overlaps unknown.
    put(35, 36).await;
    let s = scanner().await;
    let slices = [(0, 5), (5, 10), (10, 20), (20, 30), (30, 40), (40, 50)];
    let batch = s.time_range_fingerprints(&bounds(&slices));
    let single: Vec<_> = slices
        .iter()
        .map(|&(start, end)| rows(&s, start, end))
        .collect();
    assert_eq!(single, batch);
    for (i, rows) in batch.iter().enumerate() {
        match i {
            0..=2 => assert!(matches!(rows, TimeRangeRows::Fingerprint(_)), "{i}"),
            3 | 5 => assert_eq!(&TimeRangeRows::Empty, rows, "{i}"),
            _ => assert_eq!(&TimeRangeRows::Unknown, rows, "{i}"),
        }
    }
}

/// A scan fingerprints a range only when no memtable it reads covers it. A row written
/// into that range while the scan runs must not reach the scan either, or states computed
/// by the scan would not match the files the fingerprint lists.
#[tokio::test]
async fn test_scan_skips_rows_written_into_a_fingerprinted_range() {
    // Flat regions use bulk memtables. The others can use time series memtables, which
    // are simple bulk memtables when the region has no primary key.
    for (flat, memtable, tag_num) in [
        (true, None, 1),
        (false, Some("time_series"), 1),
        (false, Some("time_series"), 0),
    ] {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                default_flat_format: flat,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1, 1);
        let mut builder = CreateRequestBuilder::new().tag_num(tag_num);
        if let Some(memtable) = memtable {
            builder = builder.insert_option("memtable.type", memtable);
        }
        let request = builder.build();
        let column_schemas = crate::test_util::rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let put = |key: &str, start: usize, end: usize, value: usize| {
            let rows = if tag_num == 0 {
                (start..end)
                    .map(|ts| {
                        api::v1::helper::row(vec![
                            api::v1::value::ValueData::F64Value((value + ts - start) as f64),
                            api::v1::value::ValueData::TimestampMillisecondValue(ts as i64 * 1000),
                        ])
                    })
                    .collect()
            } else {
                crate::test_util::build_rows_for_key(key, start, end, value)
            };
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: column_schemas.clone(),
                    rows,
                },
            )
        };
        put("0", 0, 10, 0).await;
        crate::test_util::flush_region(&engine, region_id, None).await;
        put("20", 20, 22, 20).await;

        let mut scanner = engine
            .scanner(region_id, ScanRequest::default())
            .await
            .unwrap();
        // Hold a second ordinary scan open across both writes to check each
        // original range independently, not just the merged result.
        let Scanner::Seq(mut partitioned) = engine
            .scanner(region_id, ScanRequest::default())
            .await
            .unwrap()
        else {
            panic!("expected SeqScan");
        };
        let ranges = partitioned.properties().partitions[0].clone();
        assert_eq!(ranges.len(), 2);
        partitioned
            .prepare(
                PrepareRequest::default()
                    .with_ranges(ranges.iter().map(|r| vec![*r]).collect())
                    .with_target_partitions(ranges.len()),
            )
            .unwrap();
        let range = [(Timestamp::new_second(0), Timestamp::new_second(10))];
        let fingerprint = match &scanner {
            Scanner::Seq(s) => s.time_range_fingerprints(&range),
            Scanner::Unordered(s) => s.time_range_fingerprints(&range),
            Scanner::Series(s) => s.time_range_fingerprints(&range),
        };
        assert!(
            matches!(fingerprint[..], [TimeRangeRows::Fingerprint(_)]),
            "{memtable:?} {tag_num}"
        );
        // Into a series the memtable holds, and into a new one.
        put("20", 3, 4, 7777).await;
        put("late", 4, 5, 8888).await;
        let mut seen = Vec::new();
        for (index, bounds) in ranges.iter().enumerate() {
            let stream = partitioned
                .scan_partition(&Default::default(), &Default::default(), index)
                .unwrap();
            for value in collect_stream_ts(stream).await {
                let ts = Timestamp::new_millisecond(value);
                assert!(
                    bounds.start <= ts && ts < bounds.end,
                    "{ts:?} outside {bounds:?}"
                );
                seen.push(value);
            }
        }
        seen.sort_unstable();
        let expected: Vec<_> = (0..10).chain(20..22).map(|s| s * 1000_i64).collect();
        assert_eq!(seen, expected, "{memtable:?} {tag_num}");

        scanner.set_target_partitions(1);
        let output = RecordBatches::try_collect(scanner.scan().await.unwrap())
            .await
            .unwrap()
            .pretty_print()
            .unwrap();
        assert!(!output.contains("7777"), "{memtable:?} {tag_num}: {output}");
        assert!(!output.contains("8888"), "{memtable:?} {tag_num}: {output}");
        assert!(
            output.contains("1970-01-01T00:00:21"),
            "{memtable:?} {tag_num}: {output}"
        );
    }
}

#[tokio::test]
async fn test_remote_twcs_publishes_second_group_before_first_fails() {
    use common_base::Plugins;
    use store_api::compaction_task;
    use store_api::storage::FileId;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use crate::compaction::compactor::{Compactor, DefaultCompactor};
    use crate::manifest::action::RegionEdit;
    use crate::schedule::remote_job_scheduler::{
        CompactionJob, CompactionJobResult, JobId, Notifier, RemoteJob, RemoteJobResult,
        RemoteJobScheduler, RemoteJobSchedulerError, RemoteJobSchedulerRef,
    };

    struct SubmittedJob {
        id: JobId,
        job: CompactionJob,
        notifier: Box<dyn Notifier>,
    }

    impl SubmittedJob {
        fn inputs(&self) -> HashSet<FileId> {
            let [output] = self.job.picker_output.outputs.as_slice() else {
                panic!("expected one merge group per remote job");
            };
            assert!(output.inputs.len() >= 2);
            output.inputs.iter().map(|f| f.meta_ref().file_id).collect()
        }

        async fn finish(self, region_edit: crate::error::Result<RegionEdit>) {
            let result = CompactionJobResult {
                job_id: self.id,
                region_id: self.job.compaction_region.region_id,
                start_time: self.job.start_time,
                region_edit,
            };
            self.notifier
                .notify(
                    RemoteJobResult::CompactionJobResult(result),
                    self.job.waiters,
                )
                .await;
        }
    }

    struct HoldingScheduler(mpsc::UnboundedSender<SubmittedJob>);

    #[async_trait]
    impl RemoteJobScheduler for HoldingScheduler {
        async fn schedule(
            &self,
            job: RemoteJob,
            notifier: Box<dyn Notifier>,
        ) -> Result<JobId, RemoteJobSchedulerError> {
            let RemoteJob::CompactionJob(job) = job;
            let id = JobId::parse_str(&uuid::Uuid::new_v4().to_string()).unwrap();
            self.0.send(SubmittedJob { id, job, notifier }).unwrap();
            Ok(id)
        }
    }

    const WAIT: Duration = Duration::from_secs(10);
    const FAILURE: &str = "injected held job failure";
    let (tx, mut jobs) = mpsc::unbounded_channel();
    let plugins = Plugins::new();
    plugins.insert::<RemoteJobSchedulerRef>(Arc::new(HoldingScheduler(tx)));
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                max_background_compactions: 2,
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .insert_option("compaction.twcs.experimental_max_groups_per_window", "2")
        .insert_option("ttl", "forever")
        .build();
    let columns = crate::test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let option = api::v1::Option {
        key: store_api::mito_engine_options::TWCS_REMOTE_COMPACTION.to_string(),
        value: "true".to_string(),
    };
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: SetRegionOptions {
                    options: vec![SetRegionOption::try_from(&option).unwrap()],
                },
            }),
        )
        .await
        .unwrap();

    // The default 16-input cap leaves enough L0 peers for another group in this window.
    for ts in 0..20 {
        put_and_flush(&engine, region_id, &columns, ts..ts + 1).await;
    }
    let region = engine.get_region(region_id).unwrap();
    let live_ids = || {
        region
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.keys().copied())
            .collect::<HashSet<_>>()
    };
    let original = live_ids();
    assert_eq!(20, region.version().ssts.levels()[0].files.len());
    let request = || {
        engine.handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                parallelism: Some(2),
                ..Default::default()
            }),
        )
    };
    let mut caller = request();
    let both = async { (jobs.recv().await.unwrap(), jobs.recv().await.unwrap()) };
    let (held, mut second) = tokio::select! {
        result = &mut caller => panic!("request returned before both jobs were submitted: {result:?}"),
        jobs = timeout(WAIT, both) => jobs.expect("one regular pick must submit both remote jobs"),
    };
    let removed = second.inputs();
    let held_inputs = held.inputs();
    assert!(held_inputs.is_subset(&original) && held_inputs.is_disjoint(&removed));
    let compactor = DefaultCompactor::new_with_cancel_token(Default::default());
    let plan = std::mem::take(&mut second.job.picker_output);
    let target = &second.job.compaction_region;
    let merged = compactor.merge_ssts(target, plan).await.unwrap();
    region.state_control().begin_alter().unwrap();
    let (edit, _) = timeout(WAIT, compactor.update_manifest(target, merged))
        .await
        .unwrap()
        .unwrap();
    region
        .state_control()
        .finish_operation(crate::region::LeaderState::ALTERING);
    assert!(!edit.files_to_add.is_empty());
    let mut expected = &original - &removed;
    expected.extend(edit.files_to_add.iter().map(|f| f.file_id));
    second.finish(Ok(edit)).await;

    // The notifier delivers a result, not an apply acknowledgement. Once the committing
    // unit is released, only the held remote job contributes to the live phase.
    timeout(WAIT, async {
        loop {
            let tasks = engine.inspect_compaction_tasks(&[]).await.unwrap();
            if let [task] = tasks.as_slice()
                && task.completed_units == Some(1)
                && task.phase.as_ref() == compaction_task::PHASE_REMOTE
            {
                assert_eq!(Some(2), task.total_units);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker did not release the published unit independently");
    let assert_files = || async {
        let manifest = region.region_ctx.manifest().await;
        assert_eq!(expected, manifest.files.keys().copied().collect());
        assert_eq!(expected, live_ids());
    };
    assert_files().await;
    // A separate manual caller still sees the active request, not a follow-up cycle.
    let busy = timeout(WAIT, request()).await.unwrap().unwrap_err();
    assert_eq!(StatusCode::RegionBusy, busy.status_code());
    assert!(futures::poll!(&mut caller).is_pending());
    assert!(jobs.try_recv().is_err());

    let failure = crate::error::RemoteCompactionSnafu {
        region_id,
        job_id: Some(held.id),
        reason: FAILURE,
    }
    .fail();
    held.finish(failure).await;
    let err = timeout(WAIT, caller).await.unwrap().unwrap_err();
    assert!(err.output_msg().contains(FAILURE), "{err:?}");
    assert_files().await;
    assert_eq!(
        (0..20).map(|ts| ts * 1000).collect::<Vec<_>>(),
        sorted_scan_timestamps(&engine, region_id).await
    );
    engine.stop().await.unwrap();
}

/// Compaction must not turn a missing input SST into a manifest edit that forgets the file.
/// The failed unit keeps every input referenced, so restoring the object and retrying rewrites
/// the same rows instead of losing them.
#[tokio::test]
async fn test_compaction_fails_closed_on_missing_input_sst() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();
    let columns = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    for ts in 0..4 {
        put_and_flush(&engine, region_id, &columns, ts..ts + 1).await;
    }

    let region = engine.get_region(region_id).unwrap();
    let store = region.access_layer.object_store().clone();
    let table_dir = region.table_dir().to_string();
    let path_type = region.access_layer.path_type();
    let live_ids = || {
        region
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.keys().copied())
            .collect::<HashSet<_>>()
    };
    let mut files: Vec<_> = region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files().cloned())
        .collect();
    assert_eq!(4, files.len());
    files.sort_unstable_by_key(|file| file.meta_ref().sequence);
    let before = live_ids();
    // Keep the object bytes so the retry sees exactly the file that went missing.
    let missing = files[2].clone();
    let missing_path = missing.file_path(&table_dir, path_type);
    let bytes = store.read(&missing_path).await.unwrap().to_vec();
    store.delete(&missing_path).await.unwrap();

    let err = engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .expect_err("compaction must fail when a selected input is missing");
    let missing_id = missing.file_id().file_id().to_string();
    let mut chain = Vec::new();
    let mut missing_object = false;
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(&err);
    while let Some(error) = current {
        chain.push(error.to_string());
        // `source()` of a snafu variant exposes the shared `Arc<Error>` itself.
        if let Some(error) = error.downcast_ref::<crate::error::Error>() {
            missing_object |= error.is_object_not_found();
        } else if let Some(error) = error.downcast_ref::<Arc<crate::error::Error>>() {
            missing_object |= error.is_object_not_found();
        }
        current = error.source();
    }
    // Name the file it could not read. A failure reported for another SST, or a bare
    // "not found" without the file identity, must not pass this test.
    assert!(
        chain.iter().any(|message| message.contains(&missing_id)),
        "compaction failed without reporting the missing SST {missing_id}: {chain:?}"
    );
    assert!(
        missing_object,
        "compaction did not fail on a missing object: {chain:?}"
    );
    // Nothing was published: the failed unit keeps every input, including the missing one.
    assert_eq!(before, live_ids());
    assert_eq!(
        before,
        region
            .region_ctx
            .manifest()
            .await
            .files
            .keys()
            .copied()
            .collect::<HashSet<_>>()
    );

    // Restoring the object lets the next compaction rewrite the same rows.
    store.write(&missing_path, bytes).await.unwrap();
    compact(&engine, region_id).await;
    assert_eq!(1, live_ids().len());
    assert_eq!(
        (0..4).map(|ts| ts * 1000).collect::<Vec<_>>(),
        sorted_scan_timestamps(&engine, region_id).await
    );
    engine.stop().await.unwrap();
}

/// Local compaction protects the real Parquet outputs through the manifest
/// publication, then releases the job's final ownership.
#[tokio::test]
async fn test_local_compaction_output_guard_lifetime() {
    use crate::engine::flush_test::MockRegionHook;
    use crate::engine::region_hook::RegionHookRef;
    use crate::sst::file::FileFormat;
    use crate::sst::location::sst_file_path;

    let mut env = TestEnv::new().await;
    let hook = Arc::new(MockRegionHook::new());
    let plugins = common_base::Plugins::new();
    plugins.insert(hook.clone() as RegionHookRef);
    let engine = env
        .create_engine_with_plugins(MitoConfig::default(), plugins)
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let columns = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &columns, 0..1).await;
    put_and_flush(&engine, region_id, &columns, 10..11).await;
    let region = engine.get_region(region_id).unwrap();
    let registry = region.region_ctx.write_guard_registry.clone();
    let release = Arc::new(Semaphore::new(0));
    let written = hook.gate_next_sst_write(registry.clone(), release.clone());
    let compact_engine = engine.clone();
    let compaction = tokio::spawn(async move { compact(&compact_engine, region_id).await });

    let outputs = tokio::time::timeout(Duration::from_secs(30), written)
        .await
        .unwrap()
        .unwrap();
    assert!(!outputs.is_empty());
    assert!(outputs.iter().all(|id| registry.is_registered(*id)));
    {
        let version = region.version();
        for id in &outputs {
            assert!(
                !version
                    .ssts
                    .levels()
                    .iter()
                    .any(|level| level.files.contains_key(id)),
                "the compaction output must remain unpublished while its hook is parked"
            );
        }
    }
    for id in &outputs {
        assert!(
            region
                .access_layer
                .object_store()
                .exists(&sst_file_path(
                    region.access_layer.table_dir(),
                    RegionFileId::new(region_id, *id),
                    region.access_layer.path_type(),
                ))
                .await
                .unwrap()
        );
    }
    release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(30), compaction)
        .await
        .unwrap()
        .unwrap();
    let version = region.version();
    for id in outputs {
        let file = version
            .ssts
            .levels()
            .iter()
            .find_map(|level| level.files.get(&id))
            .unwrap_or_else(|| panic!("compaction output {id} must be published"));
        assert!(matches!(file.meta_ref().format, FileFormat::Parquet));
        assert!(!registry.is_registered(id));
    }
    engine.stop().await.unwrap();
}
