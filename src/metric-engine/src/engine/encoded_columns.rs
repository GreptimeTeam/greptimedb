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

//! Cache for the encoded column metadata returned by logical CREATE.

use std::sync::{Arc, Weak};

use snafu::ResultExt;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::storage::RegionId;

use crate::engine::MetricEngineInner;
use crate::error::{Result, SerializeColumnMetadataSnafu};

/// Caches the [`ColumnMetadata::encode_list`] output of one immutable physical
/// metadata snapshot.
///
/// The snapshot is held weakly so replacing a physical region's schema does not
/// keep the old snapshot alive, and a cached encoding is reused only while the
/// snapshot pointer is still the same allocation.
pub(crate) struct PhysicalColumnsEncodingCache {
    snapshot: Weak<RegionMetadata>,
    encoded: Arc<Vec<u8>>,
}

impl PhysicalColumnsEncodingCache {
    /// Creates a cache entry for `snapshot`.
    pub(crate) fn new(snapshot: &RegionMetadataRef, encoded: Arc<Vec<u8>>) -> Self {
        Self {
            snapshot: Arc::downgrade(snapshot),
            encoded,
        }
    }

    /// Returns the cached bytes if `snapshot` is the exact immutable snapshot
    /// this entry was encoded from.
    pub(crate) fn get(&self, snapshot: &RegionMetadataRef) -> Option<Arc<Vec<u8>>> {
        let cached_snapshot = self.snapshot.upgrade()?;
        Arc::ptr_eq(&cached_snapshot, snapshot).then(|| self.encoded.clone())
    }

    /// Returns whether this entry was encoded from a newer schema version than
    /// `snapshot`.
    pub(crate) fn is_newer_than(&self, snapshot: &RegionMetadataRef) -> bool {
        self.snapshot
            .upgrade()
            .is_some_and(|cached_snapshot| cached_snapshot.schema_version > snapshot.schema_version)
    }
}

impl MetricEngineInner {
    /// Returns the encoded column metadata of the physical region for a logical
    /// CREATE response.
    ///
    /// Repeated logical CREATEs on the same physical region reuse the encoding
    /// while the region serves the same immutable metadata snapshot. The state
    /// lock is held only to look up or store the shared bytes; encoding happens
    /// outside it, and callers copy the returned bytes into their response
    /// after the lock is released.
    pub(crate) fn encode_physical_columns(
        &self,
        physical_region_id: RegionId,
        snapshot: &RegionMetadataRef,
    ) -> Result<Arc<Vec<u8>>> {
        if let Some(encoded) = self
            .state
            .read()
            .unwrap()
            .cached_physical_columns_encoding(physical_region_id, snapshot)
        {
            return Ok(encoded);
        }

        let encoded = Arc::new(
            ColumnMetadata::encode_list(&snapshot.column_metadatas)
                .context(SerializeColumnMetadataSnafu)?,
        );
        self.state.write().unwrap().cache_physical_columns_encoding(
            physical_region_id,
            snapshot,
            encoded.clone(),
        );
        Ok(encoded)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use store_api::metadata::ColumnMetadata;
    use store_api::metric_engine_consts::ALTER_PHYSICAL_EXTENSION_KEY;
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::RegionRequest;
    use store_api::storage::RegionId;

    use crate::test_util::{TestEnv, alter_logical_region_request, create_logical_region_request};
    use crate::utils::to_data_region_id;

    #[tokio::test]
    async fn test_repeated_logical_create_reuses_the_encoded_columns() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let inner = engine.inner.clone();
        let physical_region_id = RegionId::new(1024, 0);
        let first_logical = RegionId::new(1025, 0);
        let second_logical = RegionId::new(1026, 0);
        env.create_physical_region(physical_region_id, "/test_dir1", vec![])
            .await;

        let create = |logical_region_id: RegionId| {
            let table_dir = format!("test/{}", logical_region_id.table_id());
            RegionRequest::Create(create_logical_region_request(
                &["job"],
                physical_region_id,
                &table_dir,
            ))
        };

        let first_response = engine
            .handle_request(first_logical, create(first_logical))
            .await
            .unwrap();
        let snapshot = env
            .mito()
            .get_metadata(to_data_region_id(physical_region_id))
            .await
            .unwrap();
        let cached = inner
            .state
            .read()
            .unwrap()
            .cached_physical_columns_encoding(physical_region_id, &snapshot)
            .expect("the first logical create must cache the encoding");

        let second_response = engine
            .handle_request(second_logical, create(second_logical))
            .await
            .unwrap();
        let snapshot_after = env
            .mito()
            .get_metadata(to_data_region_id(physical_region_id))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&snapshot, &snapshot_after));

        let cached_after = inner
            .state
            .read()
            .unwrap()
            .cached_physical_columns_encoding(physical_region_id, &snapshot_after)
            .expect("the second logical create must keep the cached encoding");
        assert!(
            Arc::ptr_eq(&cached, &cached_after),
            "the second logical create must reuse the cached encoding"
        );

        let expected = ColumnMetadata::encode_list(&snapshot.column_metadatas).unwrap();
        assert_eq!(
            first_response.extensions[ALTER_PHYSICAL_EXTENSION_KEY],
            expected
        );
        assert_eq!(
            second_response.extensions[ALTER_PHYSICAL_EXTENSION_KEY],
            expected
        );
        engine
            .handle_request(
                first_logical,
                RegionRequest::Alter(alter_logical_region_request(&["tag1"])),
            )
            .await
            .unwrap();
        let after = env
            .mito()
            .get_metadata(to_data_region_id(physical_region_id))
            .await
            .unwrap();
        let third = RegionId::new(1027, 0);
        let response = engine.handle_request(third, create(third)).await.unwrap();
        let expected_after = ColumnMetadata::encode_list(&after.column_metadatas).unwrap();
        assert_ne!(expected, expected_after);
        assert_eq!(
            response.extensions[ALTER_PHYSICAL_EXTENSION_KEY],
            expected_after
        );
    }
}
