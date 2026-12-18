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

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use common_datasource::packed_writer::WRITE_BYTES;
use common_datasource::parquet_row_group::{RowGroupEncoder, RowGroupFile};
use common_datasource::parquet_writer::ParquetCreationPolicy;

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

async fn open(batch: &RecordBatch, directory: &str) -> (RowGroupFile, RowGroupEncoder) {
    let store = object_store::secure_fs::SecureFsRoot::open(directory)
        .unwrap()
        .build_operator();
    RowGroupFile::open_with_creation(
        batch.schema(),
        store,
        "file.parquet",
        None,
        0,
        ParquetCreationPolicy::Overwrite,
    )
    .await
    .unwrap()
}

/// Both checks share one test, since they measure the heap of the process.
#[tokio::test]
async fn encoded_row_groups_use_the_memory_they_report() {
    let directory = common_test_util::temp_dir::create_temp_dir("row-group-memory");
    let directory = directory.path().to_str().unwrap();

    // The dictionary page holds almost 1 MiB and compresses to a few KiB.
    let padding = "a".repeat(10_000);
    let values = (0..100).map(|value| format!("{padding}{value:02}"));
    let values = Arc::new(StringArray::from_iter_values(values)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("tag", values)]).unwrap();
    let (_file, encoder) = open(&batch, directory).await;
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
    let values = (0..4 * WRITE_BYTES / size_of::<i64>()).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as i64
    });
    let values = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
    let (mut file, encoder) = open(&batch, directory).await;
    let group = encoder.encode(0, vec![batch], None).unwrap();
    assert!(group.encoded_bytes > 3 * WRITE_BYTES);
    let before = LIVE.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    file.push_encoded(group, None).await.unwrap();
    let extra = PEAK.load(Ordering::SeqCst) - before;
    assert!(extra < 2 * WRITE_BYTES, "{extra}");
    file.abort().await.unwrap();
}
