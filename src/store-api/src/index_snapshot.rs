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

//! Local access to the index generations referenced by one region version.

use std::collections::HashMap;

use async_trait::async_trait;
use bytes::Bytes;
use common_base::file_key::StorageFileKey;
use common_error::ext::BoxedError;
use common_time::Timestamp;
use common_time::range::TimestampRange;

use crate::metadata::RegionMetadataRef;
use crate::storage::FileRef;

/// An SST visible in the snapshot, including SSTs with no index.
pub struct SnapshotFile {
    pub file: FileRef,
    pub level: u8,
    /// Inclusive minimum and maximum event times.
    pub time_range: (Timestamp, Timestamp),
    pub file_size: u64,
    /// Zero if the manifest has no row count.
    pub num_rows: u64,
    /// Serialized partition bound recorded for this SST, when available.
    pub partition_expr: Option<String>,
}

/// Directory entry for a named blob in an SST index.
pub struct IndexBlobMetadata {
    /// Stored length, before decompression.
    pub stored_length: i64,
    /// Whether reading the payload requires decompression.
    pub is_compressed: bool,
    pub properties: HashMap<String, String>,
}

/// A snapshot pins its SSTs and their index generations until dropped.
#[async_trait]
pub trait RegionIndexSnapshot: Send + Sync {
    fn metadata(&self) -> &RegionMetadataRef;

    /// Lazily enumerates SSTs intersecting the half-open event-time range.
    /// Both bounds on SST levels and maximum file timestamps are inclusive.
    fn files(
        &self,
        range: TimestampRange,
        max_level: Option<u8>,
    ) -> Box<dyn Iterator<Item = Result<SnapshotFile, BoxedError>> + Send + '_>;

    /// Returns the scoped, versioned cache identity without reading the index.
    /// Equal keys from different snapshots refer to the same immutable index.
    fn index_file_key(&self, file: &FileRef) -> Result<StorageFileKey<FileRef>, BoxedError>;

    /// Looks up a unique directory entry without reading its payload.
    async fn blob_metadata(
        &self,
        file: &FileRef,
        key: &str,
    ) -> Result<Option<IndexBlobMetadata>, BoxedError>;

    /// Reads the decoded payload of a named blob in a pinned index.
    async fn read_blob(&self, file: &FileRef, key: &str) -> Result<Bytes, BoxedError>;
}
