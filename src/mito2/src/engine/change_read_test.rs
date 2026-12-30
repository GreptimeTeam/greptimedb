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

//! Test-only change scans for a single last-row region with non-null string tags
//! and finite float values. Writes and source capture are serialized by the fixture.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use api::v1::{OpType, Rows};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use datatypes::arrow::array::AsArray;
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::{DataType, Float64Type, TimestampMillisecondType, UInt8Type};
use futures::TryStreamExt;
use store_api::region_engine::RegionEngine;
use store_api::region_request::{RegionCreateRequest, RegionRequest};
use store_api::storage::{FileId, RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::compaction_test::compact;
use crate::read::scan_region::{ScanInput, Scanner};
use crate::read::seq_scan::SeqScan;
use crate::read::stream::ScanBatch;
use crate::sst::file::FileHandle;
use crate::test_util::{self, CreateRequestBuilder, TestEnv};

const ID: RegionId = RegionId::new(1, 1);
type Key = (String, i64);
type Image = BTreeMap<Key, f64>;

#[derive(Debug, PartialEq)]
enum Change {
    Retract(Key, f64),
    Insert(Key, f64),
}

// Resolve the predecessor only at read time. This scans the base, not a point lookup.
struct IncrementalView {
    base: Scanner,
    pending: Scanner,
}

impl IncrementalView {
    async fn read(&self) -> Vec<Change> {
        let latest = last_ops(&self.pending).await;
        let before = visible(&self.base).await;
        let mut changes = Vec::new();
        for (key, new) in latest {
            let old = before.get(&key).copied();
            if old == new {
                continue;
            }
            if let Some(value) = old {
                changes.push(Change::Retract(key.clone(), value));
            }
            if let Some(value) = new {
                changes.push(Change::Insert(key, value));
            }
        }
        changes
    }
}

// The merge reader has already deduplicated the pending sources. None is a
// tombstone, not an instruction to retract a row that never existed at C.
async fn last_ops(scanner: &Scanner) -> BTreeMap<Key, Option<f64>> {
    let mut stream = scanner.scan_batch().unwrap();
    let mut ops = BTreeMap::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let ScanBatch::RecordBatch(batch) = batch else {
            panic!("expected a flat batch")
        };
        let col = |name| batch.column_by_name(name).unwrap();
        let tags = cast(col("tag_0"), &DataType::Utf8).unwrap();
        let times = col("ts").as_primitive::<TimestampMillisecondType>();
        let fields = col("field_0").as_primitive::<Float64Type>();
        let types = col("__op_type").as_primitive::<UInt8Type>();
        for i in 0..batch.num_rows() {
            let key = (tags.as_string::<i32>().value(i).to_owned(), times.value(i));
            let value = (types.value(i) != OpType::Delete as u8).then(|| fields.value(i));
            assert!(ops.insert(key, value).is_none());
        }
    }
    ops
}

async fn visible(scanner: &Scanner) -> Image {
    let batches = RecordBatches::try_collect(scanner.scan().await.unwrap())
        .await
        .unwrap();
    let mut result = Image::new();
    for batch in batches.iter() {
        let b = batch.df_record_batch();
        let tags = b.column(0).as_string::<i32>();
        let fields = b.column(1).as_primitive::<Float64Type>();
        let times = b.column(2).as_primitive::<TimestampMillisecondType>();
        for i in 0..b.num_rows() {
            let key = (tags.value(i).into(), times.value(i));
            assert!(result.insert(key, fields.value(i)).is_none());
        }
    }
    result
}

struct Fixture {
    engine: MitoEngine,
    request: RegionCreateRequest,
}

impl Fixture {
    async fn new(env: &mut TestEnv) -> Self {
        let engine = env
            .create_engine(MitoConfig {
                min_compaction_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        env.get_schema_metadata_manager()
            .register_region_table_info(
                ID.table_id(),
                "test_table",
                "test_catalog",
                "test_schema",
                None,
                env.get_kv_backend(),
            )
            .await;
        let request = CreateRequestBuilder::new()
            .insert_option("compaction.type", "twcs")
            .insert_option("compaction.twcs.trigger_file_num", "2")
            .insert_option("memtable.type", "bulk")
            .insert_option("memtable.bulk.merge_threshold", "2")
            .insert_option("memtable.bulk.max_merge_groups", "1")
            .build();
        engine
            .handle_request(ID, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
        Self { engine, request }
    }

    async fn put(&self, tag: &str, count: usize, start: usize) {
        test_util::put_rows(
            &self.engine,
            ID,
            Rows {
                schema: test_util::rows_schema(&self.request),
                rows: test_util::build_rows_for_key(tag, 0, count, start),
            },
        )
        .await;
    }

    async fn delete(&self, tag: &str) {
        test_util::delete_rows(
            &self.engine,
            ID,
            Rows {
                schema: test_util::delete_rows_schema(&self.request),
                rows: test_util::build_delete_rows_for_key(tag, 0, 1),
            },
        )
        .await;
    }

    async fn full(&self) -> Image {
        visible(
            &self
                .engine
                .scanner(ID, ScanRequest::default())
                .await
                .unwrap(),
        )
        .await
    }

    fn files(&self) -> BTreeMap<FileId, FileHandle> {
        self.engine
            .get_region(ID)
            .unwrap()
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
            .map(|f| (f.meta_ref().file_id, f.clone()))
            .collect()
    }

    // The fixture waits for each flush with automatic compaction disabled.
    // A live subscriber cannot infer flush provenance by polling the manifest.
    async fn flush_one(&self) -> FileHandle {
        let before = self.files();
        test_util::flush_region(&self.engine, ID, None).await;
        let mut added = self
            .files()
            .into_iter()
            .filter(|(id, _)| !before.contains_key(id));
        let (_, file) = added.next().unwrap();
        assert!(added.next().is_none());
        file
    }

    async fn rewrite(&self) -> FileHandle {
        let inputs = self.files().into_keys().collect::<BTreeSet<_>>();
        assert_eq!(inputs.len(), 3);
        compact(&self.engine, ID).await;
        let output = self.files();
        assert_eq!(output.len(), 1);
        let (id, file) = output.into_iter().next().unwrap();
        assert!(!inputs.contains(&id));
        file
    }

    async fn capture(&self, memory_only: bool) -> ScanInput {
        let mut scan = self
            .engine
            .scan_region(
                ID,
                ScanRequest {
                    snapshot_on_scan: true,
                    skip_sst_files: memory_only,
                    ..Default::default()
                },
            )
            .unwrap();
        scan.keep_fixed_columns();
        scan.set_filter_deleted(false);
        scan.scan_input().await.unwrap()
    }
}

#[tokio::test]
async fn test_lazy_retractions_after_compaction() {
    let mut env = TestEnv::new().await;
    let f = Fixture::new(&mut env).await;
    f.put("a", 2, 10).await;
    f.put("b", 1, 11).await;
    f.put("s", 1, 12).await;
    f.flush_one().await;
    let mut oracle = f.full().await;
    let base = f
        .engine
        .scanner(
            ID,
            ScanRequest {
                snapshot_on_scan: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    f.put("a", 1, 20).await;
    f.put("x", 1, 88).await;
    let first = f.flush_one().await;
    f.put("a", 1, 30).await;
    f.delete("x").await;
    f.delete("b").await;
    f.put("s", 1, 12).await;
    let second = f.flush_one().await;
    f.put("y", 1, 60).await;
    let expected = f.full().await;
    let tail = f.capture(true).await;
    let pending = tail
        .with_sources(vec![first, second], tail.memtables.clone())
        .unwrap();
    let view = IncrementalView {
        base,
        pending: Scanner::Seq(SeqScan::new(pending)),
    };

    // No reads through the view until the original files leave the current version.
    f.put("a", 1, 40).await;
    f.rewrite().await;
    assert_eq!(f.full().await[&("a".into(), 0)], 40.0);
    let changes = view.read().await;
    assert_eq!(
        changes,
        vec![
            Change::Retract(("a".into(), 0), 10.0),
            Change::Insert(("a".into(), 0), 30.0),
            Change::Retract(("b".into(), 0), 11.0),
            Change::Insert(("y".into(), 0), 60.0),
        ]
    );
    assert_eq!(view.read().await, changes);
    for change in changes {
        match change {
            Change::Retract(key, value) => assert_eq!(oracle.remove(&key), Some(value)),
            Change::Insert(key, value) => assert_eq!(oracle.insert(key, value), None),
        }
    }
    assert_eq!(oracle, expected);
}

// Alternative to tracking every flush: discover candidates from both sides of
// the source difference. Treat all memory ranges as changed, even for the same
// memtable ID. Only the fixture's immutable local files have stable identities.
async fn candidate_keys(source: &ScanInput, other: &ScanInput) -> BTreeSet<Key> {
    let shared = other
        .files
        .iter()
        .map(|f| f.meta_ref().file_id)
        .collect::<BTreeSet<_>>();
    let files = source
        .files
        .iter()
        .filter(|f| !shared.contains(&f.meta_ref().file_id))
        .cloned()
        .collect();
    let input = source
        .with_sources(files, source.memtables.clone())
        .unwrap();
    last_ops(&Scanner::Seq(SeqScan::new(input)))
        .await
        .into_keys()
        .collect()
}

#[tokio::test]
async fn test_removed_files_reveal_deletes_after_tombstone_cleanup() {
    let mut env = TestEnv::new().await;
    let f = Fixture::new(&mut env).await;
    f.put("a", 1, 10).await;
    f.put("b", 1, 11).await;
    f.flush_one().await;
    let base = f.capture(false).await;
    f.put("a", 1, 20).await;
    f.flush_one().await;
    f.delete("b").await;
    f.flush_one().await;
    let before_rewrite = f.capture(false).await;
    let deleted = ("b".to_owned(), 0);
    assert!(
        candidate_keys(&before_rewrite, &base)
            .await
            .contains(&deleted)
    );
    drop(before_rewrite);
    assert_eq!(f.rewrite().await.meta_ref().num_rows, 1);
    let end = f.capture(false).await;
    assert!(!candidate_keys(&end, &base).await.contains(&deleted));
    assert!(candidate_keys(&base, &end).await.contains(&deleted));
    assert_eq!(f.full().await, Image::from([(("a".into(), 0), 20.0)]));
}

#[tokio::test]
async fn test_capture_parts_before_in_memory_dedup() {
    let mut env = TestEnv::new().await;
    let f = Fixture::new(&mut env).await;
    f.put("a", 1024, 10).await;
    let old = f.full().await;
    let snapshot = f.engine.read_snapshot(ID).unwrap();
    let bound = ScanRequest {
        snapshot_on_scan: true,
        ..Default::default()
    };
    let early = f.engine.scanner(ID, bound.clone()).await.unwrap();
    f.put("a", 1024, 30).await;
    for mem in f
        .engine
        .get_region(ID)
        .unwrap()
        .version()
        .memtables
        .list_memtables()
    {
        mem.compact(false).unwrap();
    }
    assert!(f.files().is_empty());
    assert_eq!(old.len(), 1024);
    assert_eq!(visible(&early).await, old);
    assert_eq!(f.full().await[&("a".into(), 0)], 30.0);
    // Characterize the current gap: a Version still points to mutable parts.
    let delayed = snapshot
        .scan_region(bound)
        .unwrap()
        .scanner()
        .await
        .unwrap();
    assert!(visible(&delayed).await.is_empty());
}

#[tokio::test]
async fn test_flush_collapses_distinct_histories() {
    for initial in [10, 11] {
        let mut env = TestEnv::new().await;
        let f = Fixture::new(&mut env).await;
        f.put("a", 1, initial).await;
        let seq = f.engine.get_committed_sequence(ID).await.unwrap();
        let bound = ScanRequest {
            memtable_max_sequence: Some(seq),
            ..Default::default()
        };
        f.put("a", 1, 30).await;
        let old = f.engine.scanner(ID, bound.clone()).await.unwrap();
        assert_eq!(f.flush_one().await.meta_ref().num_rows, 1);
        assert_eq!(
            visible(&old).await,
            Image::from([(("a".into(), 0), initial as f64)])
        );
        assert_eq!(f.full().await, Image::from([(("a".into(), 0), 30.0)]));
        let error = f.engine.scanner(ID, bound).await.err().unwrap();
        assert_eq!(error.status_code(), StatusCode::RequestOutdated);
    }
}
