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

//! Compares the memory that encoded row groups report with the heap they use.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{ArrayRef, BinaryArray, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use common_datasource::packed_writer::{
    FS_WRITE_BYTES, PackedTableWriter, PackedWriter, WRITE_BYTES,
};
use common_datasource::parquet_row_group::{RowGroupEncoder, RowGroupFile};
use common_datasource::parquet_writer::{ParquetCreationPolicy, ParquetWriterLimits};
use object_store::ObjectStore;
use object_store::secure_fs::SecureFsRoot;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

struct CountingAllocator;

// Safety: every call is forwarded to the system allocator unchanged.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Ordering::SeqCst) + layout.size();
        PEAK.fetch_max(live, Ordering::SeqCst);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn local_store(directory: &str) -> ObjectStore {
    SecureFsRoot::open(directory).unwrap().build_operator()
}

async fn open(
    batch: &RecordBatch,
    directory: &str,
    limits: Option<ParquetWriterLimits>,
) -> (RowGroupFile, RowGroupEncoder) {
    RowGroupFile::open_with_creation(
        batch.schema(),
        local_store(directory),
        "file.parquet",
        limits,
        0,
        ParquetCreationPolicy::Overwrite,
    )
    .await
    .unwrap()
}

/// All checks share one test, since they measure the heap of the process.
#[tokio::test]
async fn encoded_row_groups_use_the_memory_they_report() {
    let directory = common_test_util::temp_dir::create_temp_dir("row-group-memory");
    let directory = directory.path().to_str().unwrap();

    // The dictionary page holds almost 1 MiB and compresses to a few KiB.
    let padding = "a".repeat(10_000);
    let values = (0..100).map(|value| format!("{padding}{value:02}"));
    let values = Arc::new(StringArray::from_iter_values(values)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("tag", values)]).unwrap();
    let (_file, encoder) = open(&batch, directory, None).await;
    let before = LIVE.load(Ordering::SeqCst);
    let group = encoder.encode(0, vec![batch.clone()], None).unwrap();
    let used = LIVE.load(Ordering::SeqCst) - before;
    let uncompressed = group.chunks[0].close().metadata.uncompressed_size() as usize;
    assert!(uncompressed > 1_000_000, "{uncompressed}");
    assert!(group.encoded_bytes < 100_000, "{}", group.encoded_bytes);
    // Column statistics keep a few copies of the smallest and largest value.
    let metadata = 10 * padding.len();
    assert!(
        used <= group.encoded_bytes + metadata,
        "{used} {}",
        group.encoded_bytes
    );

    // Appending a row group of several parts moves its memory instead of copying it.
    let mut state = 17u64;
    let values = (0..7 * WRITE_BYTES / 2 / size_of::<i64>()).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as i64
    });
    let values = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
    let (object, object_encoder) = open(&batch, directory, None).await;
    let pack = PackedWriter::new(local_store(directory)).unwrap();
    let table = PackedTableWriter::new(pack, "t".into(), 0, false);
    let (packed, packed_encoder) =
        RowGroupFile::open_packed(batch.schema(), None, 0, table).unwrap();
    for (mut file, encoder) in [(object, object_encoder), (packed, packed_encoder)] {
        let opened = LIVE.load(Ordering::SeqCst);
        let group = encoder.encode(0, vec![batch.clone()], None).unwrap();
        assert!(group.encoded_bytes > 3 * WRITE_BYTES);
        let before = LIVE.load(Ordering::SeqCst);
        PEAK.store(before, Ordering::SeqCst);
        file.push_encoded(group, None).await.unwrap();
        let extra = PEAK.load(Ordering::SeqCst) - before;
        assert!(extra < 2 * WRITE_BYTES, "{extra}");
        // The chunks that a local file holds back do not keep the row group in memory.
        let retained = LIVE.load(Ordering::SeqCst) - opened;
        assert_eq!(file.max_retained_bytes(), 2 * FS_WRITE_BYTES);
        assert!(retained < 3 * FS_WRITE_BYTES, "{retained}");
        file.abort().await.unwrap();
    }

    // What a file keeps for its footer does not depend on the values. Parquet cannot
    // shorten the largest value of a column if its prefix repeats 0x7f or 0xff.
    const ROW_GROUPS: usize = 100;
    const ROWS: usize = 40;
    let limits = ParquetWriterLimits {
        row_group_rows: ROWS,
        flush_threshold_bytes: usize::MAX,
        max_row_groups: ROW_GROUPS,
    };
    for (byte, is_utf8) in [(b'a', true), (0x7f, true), (0xff, false)] {
        let batch = |ordinal: usize| {
            let values = (0..ROWS).map(|row| {
                let mut value = vec![byte; 64 * 1024];
                value.extend(format!("{:08}", ordinal * ROWS + row).bytes());
                value
            });
            let values = BinaryArray::from_iter_values(values);
            let values = if is_utf8 {
                Arc::new(StringArray::try_from_binary(values).unwrap()) as ArrayRef
            } else {
                Arc::new(values)
            };
            RecordBatch::try_from_iter([("tag", values)]).unwrap()
        };
        let (mut file, encoder) = open(&batch(0), directory, Some(limits)).await;
        let before = LIVE.load(Ordering::SeqCst);
        let mut reported = 0;
        for ordinal in 0..ROW_GROUPS {
            let group = encoder.encode(ordinal, vec![batch(ordinal)], None).unwrap();
            reported = file.push_encoded(group, None).await.unwrap();
        }
        let metadata = (LIVE.load(Ordering::SeqCst) - before).saturating_sub(reported);
        assert!(metadata < ROW_GROUPS * 4096, "{byte:#x}: {metadata}");
        file.finish(None).await.unwrap();
    }
}
