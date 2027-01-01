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

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use api::v1::{OpType, Rows};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use common_time::Timestamp;
use datafusion_common::ScalarValue;
use datafusion_expr::{col, lit};
use datatypes::arrow::array::AsArray;
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::{DataType, Float64Type, TimestampMillisecondType, UInt8Type};
use datatypes::arrow::record_batch::RecordBatch;
use futures::{Stream, StreamExt, TryStreamExt};
use store_api::region_engine::RegionEngine;
use store_api::region_request::{RegionCreateRequest, RegionRequest};
use store_api::storage::{FileId, RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::compaction_test::compact;
use crate::read::scan_region::{PredicateGroup, ScanInput, Scanner};
use crate::read::seq_scan::SeqScan;
use crate::sst::file::FileHandle;
use crate::test_util::{self, CreateRequestBuilder, TestEnv};

const ID: RegionId = RegionId::new(1, 1);
type Key = (String, i64);
type Image = BTreeMap<Key, f64>;

// A projected row and its logical __diff, not the physical __op_type.
#[derive(Debug, PartialEq)]
struct Change(Key, f64, i64);

// Count what crosses the reader boundary, not physical I/O or prefetch.
#[derive(Default)]
struct Reads {
    batch_rows: Cell<usize>,
    yielded: Cell<usize>,
    batches: Cell<usize>,
}

// Reuse the all-ranges merge reader for global key order. This only reads;
// it neither schedules compaction nor changes any source. The fixture uses
// single ASCII tags, whose order matches the encoded primary key order.
fn batches(input: &ScanInput, reads: &Reads) -> impl Stream<Item = RecordBatch> {
    async_stream::stream! {
        if input.files.is_empty() && input.memtables.is_empty() {
            return;
        }
        let mut ordered = input.with_sources(input.files.clone(), input.memtables.clone()).unwrap();
        ordered.compaction = true;
        let scan = SeqScan::new(ordered);
        let mut stream = scan.build_flat_reader_for_compaction().await.unwrap();
        while let Some(batch) = stream.try_next().await.unwrap() {
            reads.batch_rows.set(reads.batch_rows.get() + batch.num_rows());
            if batch.num_rows() != 0 {
                reads.batches.set(reads.batches.get() + 1);
                yield batch;
            }
        }
    }
}

fn rows(
    stream: impl Stream<Item = RecordBatch>,
    reads: &Reads,
) -> impl Stream<Item = (Key, Option<f64>)> {
    async_stream::stream! {
        let mut stream = std::pin::pin!(stream);
        while let Some(batch) = stream.next().await {
            let col = |name| batch.column_by_name(name).unwrap();
            let tags = cast(col("tag_0"), &DataType::Utf8).unwrap();
            let times = col("ts").as_primitive::<TimestampMillisecondType>();
            let fields = col("field_0").as_primitive::<Float64Type>();
            let types = col("__op_type").as_primitive::<UInt8Type>();
            for i in 0..batch.num_rows() {
                let key = (tags.as_string::<i32>().value(i).to_owned(), times.value(i));
                let value = (types.value(i) != OpType::Delete as u8).then(|| fields.value(i));
                reads.yielded.set(reads.yielded.get() + 1);
                yield (key, value);
            }
        }
    }
}

// One ordinary snapshot retained across reads. Acknowledgment replaces it
// with the already captured end of the round, never a fresh scan at ACK time.
struct Round<'a> {
    previous: &'a ScanInput,
    delta: ScanInput,
    end: ScanInput,
}

type Bounds = (Timestamp, Timestamp);

fn extend(bounds: Option<Bounds>, (start, end): Bounds) -> Bounds {
    bounds.map_or((start, end), |(lo, hi)| (lo.min(start), hi.max(end)))
}

// Only narrow the retained reader, never the snapshot promoted at ACK.
// This fixture has no request predicates and uses millisecond timestamps.
fn narrow(input: &ScanInput, (lo, hi): Bounds) -> ScanInput {
    let overlaps = |(start, end): Bounds| start <= hi && lo <= end;
    let files = input
        .files
        .iter()
        .filter(|f| overlaps(f.time_range()))
        .cloned()
        .collect();
    let memory = input
        .memtables
        .iter()
        .filter(|m| m.container_time_range().is_none_or(overlaps))
        .cloned()
        .collect();
    let mut narrowed = input.with_sources(files, memory).unwrap();
    let ts = |t: Timestamp| lit(ScalarValue::TimestampMillisecond(Some(t.value()), None));
    narrowed.predicate = PredicateGroup::new(
        input.region_metadata(),
        &[col("ts").gt_eq(ts(lo)), col("ts").lt_eq(ts(hi))],
    )
    .unwrap();
    narrowed
}

#[derive(Clone, Copy, Debug)]
enum Pruning {
    Full,
    Source,
    Probe(Option<Bounds>),
    Reuse,
}

fn batch_bounds(batch: &RecordBatch) -> Bounds {
    // Across series the timestamp can go backwards. Include deletes too.
    let times = batch
        .column_by_name("ts")
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    let values = times.values().iter().copied();
    (
        Timestamp::new_millisecond(values.clone().min().unwrap()),
        Timestamp::new_millisecond(values.max().unwrap()),
    )
}

impl Round<'_> {
    // Include tombstones. One unknown container disables this optimization.
    fn source_bounds(&self) -> Option<Bounds> {
        let mut bounds = None;
        for file in &self.delta.files {
            bounds = Some(extend(bounds, file.time_range()));
        }
        for range in &self.delta.memtables {
            bounds = Some(extend(bounds, range.container_time_range()?));
        }
        bounds
    }

    fn changes(&self) -> impl Stream<Item = Change> {
        self.measured_changes(Default::default(), Default::default(), Pruning::Reuse)
    }

    fn measured_changes(
        &self,
        base: Rc<Reads>,
        delta: Rc<Reads>,
        pruning: Pruning,
    ) -> impl Stream<Item = Change> {
        async_stream::stream! {
            let mut stream = std::pin::pin!(batches(&self.delta, &delta).fuse().peekable());
            let Some(first) = stream.next().await else { return };
            let bounds = match pruning {
                Pruning::Full => None,
                Pruning::Probe(bounds) => bounds,
                Pruning::Reuse if stream.as_mut().peek().await.is_none() => Some(batch_bounds(&first)),
                Pruning::Reuse | Pruning::Source => self.source_bounds(),
            };
            // Peek preserves the second batch; replay the first without reopening the scan.
            let replay = futures::stream::iter([first]).chain(stream);
            let mut updates = std::pin::pin!(rows(replay, &delta));
            let narrowed = bounds.map(|range| narrow(self.previous, range));
            let previous = narrowed.as_ref().unwrap_or(self.previous);
            let mut old = std::pin::pin!(rows(batches(previous, &base), &base).peekable());
            while let Some((key, new)) = updates.next().await {
                while old.as_mut().peek().await.is_some_and(|(k,_)| k < &key) {
                    old.next().await;
                }
                let before = old.as_mut().peek().await
                    .filter(|(k, _)| k == &key)
                    .and_then(|(_, value)| *value);
                if before == new { continue; }
                if let Some(value) = before { yield Change(key.clone(), value, -1); }
                if let Some(value) = new { yield Change(key, value, 1); }
            }
        }
    }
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

    async fn snapshot(&self) -> ScanInput {
        let mut scan = self
            .engine
            .scan_region(
                ID,
                ScanRequest {
                    snapshot_on_scan: true,
                    ..Default::default()
                },
            )
            .unwrap();
        scan.keep_fixed_columns();
        scan.scan_input().await.unwrap()
    }

    // The fixture supplies every flush output since C, before it can be rewritten.
    // In these runs flushes cover consecutive writes, with no older outstanding
    // immutable tables. A flush straddling C can repeat unchanged keys.
    async fn round<'a>(&self, previous: &'a ScanInput, files: Vec<FileHandle>) -> Round<'a> {
        let end = self.snapshot().await;
        let c = previous.snapshot_sequence.unwrap();
        let flushed = self.engine.get_region(ID).unwrap().flushed_sequence();
        assert_eq!(flushed > c, !files.is_empty());
        let mut scan = self
            .engine
            .scan_region(
                ID,
                ScanRequest {
                    skip_sst_files: true,
                    memtable_min_sequence: Some(c.max(flushed)),
                    memtable_max_sequence: end.snapshot_sequence,
                    ..Default::default()
                },
            )
            .unwrap();
        scan.keep_fixed_columns();
        scan.set_filter_deleted(false);
        let mut delta = scan.scan_input().await.unwrap();
        delta.files = files;
        Round {
            previous,
            delta,
            end,
        }
    }
}

fn apply(image: &mut Image, changes: Vec<Change>) {
    for Change(key, value, diff) in changes {
        match diff {
            -1 => assert_eq!(image.remove(&key), Some(value)),
            1 => assert_eq!(image.insert(key, value), None),
            _ => panic!("unexpected weight {diff}"),
        }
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
    let previous = f.snapshot().await;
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
    // Even the H snapshot cannot supply the missing tombstone after the rewrite.
    assert_eq!(f.rewrite().await.meta_ref().num_rows, 3);
    let round = f.round(&previous, vec![first, second]).await;
    f.put("a", 1, 40).await;
    let changes = round.changes().collect::<Vec<_>>().await;
    assert_eq!(
        changes,
        vec![
            Change(("a".into(), 0), 10.0, -1),
            Change(("a".into(), 0), 30.0, 1),
            Change(("b".into(), 0), 11.0, -1),
            Change(("y".into(), 0), 60.0, 1)
        ]
    );
    assert_eq!(round.changes().collect::<Vec<_>>().await, changes);
    apply(&mut oracle, changes);
    assert_eq!(oracle, expected);
    let next = f.round(&round.end, vec![]).await;
    apply(&mut oracle, next.changes().collect().await);
    assert_eq!(oracle, f.full().await);
}

#[tokio::test]
async fn test_frequent_reads_across_flushes() {
    let mut env = TestEnv::new().await;
    let f = Fixture::new(&mut env).await;
    f.put("a", 2, 10).await;
    let mut previous = f.snapshot().await;
    let mut oracle = f.full().await;
    for i in 1..=100 {
        if i % 5 != 0 {
            f.put("a", 1, i).await;
            f.put("a", 1, i + 100).await;
            if i % 2 == 0 {
                f.delete("b").await;
            } else {
                f.put("b", 1, i).await;
            }
        }
        let mut files = vec![];
        if i % 31 == 0 {
            files.push(f.flush_one().await);
        }
        if i == 93 {
            f.rewrite().await;
        }
        let round = f.round(&previous, files).await;
        let changes = round.changes().collect::<Vec<_>>().await;
        assert_eq!(changes.is_empty(), i % 5 == 0);
        apply(&mut oracle, changes);
        assert_eq!(oracle, f.full().await, "round {i}");
        previous = round.end;
    }
}

#[tokio::test]
async fn test_independent_acknowledgments() {
    let mut env = TestEnv::new().await;
    let f = Fixture::new(&mut env).await;
    let empty = f.snapshot().await;
    f.put("a", 1, 10).await;
    let first = f.round(&empty, vec![]).await;
    let key = ("a".to_string(), 0);
    assert_eq!(
        first.changes().collect::<Vec<_>>().await,
        vec![Change(key.clone(), 10.0, 1)]
    );
    let fast = first.end;
    f.put("a", 1, 20).await;
    let slow = f.round(&empty, vec![]).await;
    f.delete("a").await;
    f.put("a", 1, 30).await;
    let latest = f.round(&fast, vec![]).await;
    assert_eq!(
        latest.changes().collect::<Vec<_>>().await,
        vec![Change(key.clone(), 10.0, -1), Change(key.clone(), 30.0, 1)]
    );
    drop(latest);
    assert_eq!(
        slow.changes().collect::<Vec<_>>().await,
        vec![Change(key.clone(), 20.0, 1)]
    );
    let catch_up = f.round(&slow.end, vec![]).await;
    assert_eq!(
        catch_up.changes().collect::<Vec<_>>().await,
        vec![Change(key.clone(), 20.0, -1), Change(key, 30.0, 1)]
    );
}

#[tokio::test]
async fn test_capture_parts_before_in_memory_dedup() {
    let mut env = TestEnv::new().await;
    let f = Fixture::new(&mut env).await;
    f.put("a", 1024, 10).await;
    let old = f.full().await;
    let previous = f.snapshot().await;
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
    let round = f.round(&previous, vec![]).await;
    let mut image = old;
    apply(&mut image, round.changes().collect().await);
    assert_eq!(image, f.full().await);
    f.put("a", 1, 40).await;
    let sparse = f.round(&round.end, vec![]).await;
    assert_eq!(
        sparse.changes().collect::<Vec<_>>().await,
        vec![
            Change(("a".into(), 0), 30.0, -1),
            Change(("a".into(), 0), 40.0, 1),
        ]
    );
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

// Run explicitly with --run-ignored ignored-only --no-capture. Keep the
// full-read oracle and fixture writes outside the measured reader.
#[tokio::test]
#[ignore = "diagnostic for source retention and logical read amplification"]
async fn test_change_scan_cost() {
    const N: usize = 32_768;
    let mut env = TestEnv::new().await;
    let f = Fixture::new(&mut env).await;
    let usage = || f.engine.inner.workers.write_buffer_usage();
    let initial = usage();
    f.put("a", N, 0).await;
    let first = f.snapshot().await;
    let second = f.snapshot().await;
    let live = usage();
    f.flush_one().await;
    let both = usage();
    drop(first);
    let one = usage();
    drop(second);
    let released = usage();
    eprintln!(
        "buffer bytes: initial={initial} live={live} after_flush={both} one={one} released={released}"
    );
    assert!(one > initial);
    assert_eq!(released, initial);

    let mut previous = f.snapshot().await;
    for (label, start, count) in [
        ("empty", 0, 0),
        ("first", 0, 1),
        ("middle", N / 2, 1),
        ("last", N - 1, 1),
        ("tail", N - 1024, 1024),
    ] {
        if count != 0 {
            test_util::put_rows(
                &f.engine,
                ID,
                Rows {
                    schema: test_util::rows_schema(&f.request),
                    rows: test_util::build_rows_for_key("a", start, start + count, 2 * N),
                },
            )
            .await;
        }
        let round = f.round(&previous, vec![]).await;
        let changes = compare_reads(&round, label, count).await;
        assert_eq!(changes.len(), 2 * count);
        previous = round.end;
    }
    drop(previous);
    f.flush_one().await;
    f.put("a", N, 3 * N).await;
    f.flush_one().await;
    let sizes = f
        .files()
        .into_iter()
        .map(|(id, file)| (id, file.size()))
        .collect::<BTreeMap<_, _>>();
    let retained = async || {
        let snapshot = f
            .engine
            .get_snapshot_of_file_refs([ID], Default::default())
            .await
            .unwrap();
        let refs = snapshot.file_refs.get(&ID).into_iter().flatten();
        refs.filter_map(|r| sizes.get(&r.file_id)).sum::<u64>()
    };
    let first = f.snapshot().await;
    let second = f.snapshot().await;
    let output = f.rewrite().await;
    let both = retained().await;
    drop(first);
    let one = retained().await;
    drop(second);
    let released = retained().await;
    eprintln!(
        "SST data bytes: inputs={:?} output={} both={both} one={one} released={released}",
        sizes.values(),
        output.size()
    );
    assert_eq!(both, sizes.values().copied().sum::<u64>());
    assert_eq!(one, both);
    assert_eq!(released, 0);
}

async fn compare_reads(round: &Round<'_>, label: &str, count: usize) -> Vec<Change> {
    let probe = Reads::default();
    let exact = batches(&round.delta, &probe)
        .fold(None, |bounds, batch| async move {
            Some(extend(bounds, batch_bounds(&batch)))
        })
        .await;
    let mut expected = None;
    for mode in [
        Pruning::Full,
        Pruning::Source,
        Pruning::Probe(exact),
        Pruning::Reuse,
    ] {
        let base = Rc::new(Reads::default());
        let delta = Rc::new(Reads::default());
        let changes = round
            .measured_changes(base.clone(), delta.clone(), mode)
            .collect::<Vec<_>>()
            .await;
        let extra = if matches!(mode, Pruning::Probe(_)) {
            probe.batch_rows.get()
        } else {
            0
        };
        eprintln!(
            "{label}/{mode:?}: keys={count} base_cursor={} base_batches={} delta_batches={} chunks={} signed={}",
            base.yielded.get(),
            base.batch_rows.get(),
            delta.batch_rows.get() + extra,
            delta.batches.get(),
            changes.len()
        );
        assert_eq!(delta.batch_rows.get(), count);
        if let Some(original) = &expected {
            assert_eq!(&changes, original);
        } else {
            expected = Some(changes);
        }
    }
    expected.unwrap()
}

#[tokio::test]
#[ignore = "diagnostic for change scan pruning limits"]
async fn test_change_scan_pruning_limits() {
    const N: usize = 8192;
    let mut env = TestEnv::new().await;
    let f = Fixture::new(&mut env).await;
    for tag in ["a", "b", "c", "d"] {
        f.put(tag, N, 0).await;
    }
    let mut oracle = f.full().await;
    for (index, (name, spans)) in [
        ("memory", vec![("d", N - 1, N)]),
        ("series", vec![("d", N - 1, N)]),
        ("wide", vec![("a", N - 1, N), ("d", 0, 1)]),
        ("large", vec![("a", 0, N), ("b", 0, N), ("d", 0, N)]),
    ]
    .into_iter()
    .enumerate()
    {
        if name == "series" {
            f.flush_one().await;
        }
        let previous = f.snapshot().await;
        let mut count = 0;
        for (tag, start, end) in spans {
            count += end - start;
            test_util::put_rows(
                &f.engine,
                ID,
                Rows {
                    schema: test_util::rows_schema(&f.request),
                    rows: test_util::build_rows_for_key(tag, start, end, (index + 2) * N),
                },
            )
            .await;
        }
        let round = f.round(&previous, vec![]).await;
        apply(&mut oracle, compare_reads(&round, name, count).await);
        assert_eq!(oracle, f.full().await);
    }
}
