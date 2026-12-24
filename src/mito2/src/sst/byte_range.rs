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

//! Byte-range reads shared by Parquet, Narthex, and index readers.

use std::ops::Range;
use std::time::Instant;

use bytes::Bytes;
use common_telemetry::trace;
use object_store::ObjectStore;

/// Maximum number of concurrent range reads per reader.
pub(crate) const FETCH_PARALLELISM: usize = 8;

/// Default maximum gap in bytes between ranges coalesced into one read.
pub(crate) const MERGE_GAP: usize = 512 * 1024;

/// Fetches ranges in request order, coalescing gaps up to `gap` bytes.
pub(crate) async fn fetch(
    store: &ObjectStore,
    path: &str,
    ranges: &[Range<u64>],
    gap: usize,
) -> object_store::Result<Vec<Bytes>> {
    let start = Instant::now();

    let reader = store
        .reader_with(path)
        .concurrent(FETCH_PARALLELISM)
        .gap(gap)
        .await?;
    let result = fetch_from_reader(&reader, ranges.to_vec()).await?;

    trace!(
        "Fetch {} bytes from '{}' in object store, cost: {:?}",
        result.iter().map(Bytes::len).sum::<usize>(),
        path,
        start.elapsed()
    );

    Ok(result)
}

/// Fetches ranges through an existing reader, preserving its I/O settings.
pub(crate) async fn fetch_from_reader(
    reader: &object_store::Reader,
    ranges: Vec<Range<u64>>,
) -> object_store::Result<Vec<Bytes>> {
    reader
        .fetch(ranges)
        .await
        .map(|buffers| buffers.into_iter().map(|b| b.to_bytes()).collect())
}
