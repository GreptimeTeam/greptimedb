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

//! Internal states of metric engine

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use api::v1::SemanticType;
use common_time::timestamp::TimeUnit;
use snafu::OptionExt;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{ColumnMetadata, RegionMetadataRef};
use store_api::storage::RegionId;

use crate::engine::encoded_columns::PhysicalColumnsEncodingCache;
use crate::engine::options::PhysicalRegionOptions;
use crate::engine::region_metadata::LogicalColumns;
use crate::error::{PhysicalRegionNotFoundSnafu, Result};
use crate::metrics::{LOGICAL_REGION_COUNT, PHYSICAL_REGION_COUNT};
use crate::utils::to_data_region_id;

pub struct PhysicalRegionState {
    logical_regions: HashSet<RegionId>,
    /// Columns of the physical region, wrapped in an [`Arc`] so that hot read
    /// paths (e.g. write request verification) can hold a cheap snapshot
    /// instead of deep-cloning the whole map on every row batch.
    physical_columns: Arc<HashMap<String, ColumnMetadata>>,
    /// Encoding of [`physical_columns`](#structfield.physical_columns) for the current
    /// immutable metadata snapshot, reused by repeated logical CREATEs on this physical region.
    /// One entry per active physical region; removed with the region state.
    physical_columns_encoding: Option<PhysicalColumnsEncodingCache>,
    /// Name of the time index column, cached at region load so that the write
    /// path doesn't have to scan `physical_columns` for the timestamp on every
    /// row batch. The time index is fixed at region creation and never
    /// changes, so this stays in sync with `physical_columns`.
    time_index_column_name: String,
    /// Physical field columns, kept separate from potentially thousands of tags
    /// because only fields need default filling.
    physical_fields: Arc<Vec<ColumnMetadata>>,
    primary_key_encoding: PrimaryKeyEncoding,
    options: PhysicalRegionOptions,
    time_index_unit: TimeUnit,
    /// Serializes adding columns to this physical region: the column existence
    /// check, the column id allocation and the physical ALTER that installs the
    /// columns. Column ids are derived from the current metadata, so two
    /// concurrent add-column requests on logical regions sharing this physical
    /// region could otherwise assign the same id to different columns.
    ///
    /// Callers clone the [`Arc`] out of the state and hold it across the
    /// physical alter; see [`crate::data_region::DataRegion::add_columns`].
    column_add_lock: Arc<tokio::sync::Mutex<()>>,
}

impl PhysicalRegionState {
    pub fn new(
        physical_columns: HashMap<String, ColumnMetadata>,
        primary_key_encoding: PrimaryKeyEncoding,
        options: PhysicalRegionOptions,
        time_index_unit: TimeUnit,
    ) -> Self {
        // Safety: a valid physical region always has exactly one time index
        // column; callers validate this before reaching here (see
        // `create_data_region_request` and the open path).
        let time_index_column_name = physical_columns
            .iter()
            .find(|(_, meta)| meta.semantic_type == SemanticType::Timestamp)
            .map(|(name, _)| name.clone())
            .unwrap_or_default();
        let physical_fields = physical_columns
            .values()
            .filter(|meta| meta.semantic_type == SemanticType::Field)
            .cloned()
            .collect();
        Self {
            logical_regions: HashSet::new(),
            physical_columns: Arc::new(physical_columns),
            physical_columns_encoding: None,
            time_index_column_name,
            physical_fields: Arc::new(physical_fields),
            primary_key_encoding,
            options,
            time_index_unit,
            column_add_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Returns the lock that serializes adding columns to this physical region.
    pub fn column_add_lock(&self) -> &Arc<tokio::sync::Mutex<()>> {
        &self.column_add_lock
    }

    /// Returns a reference to the logical region ids.
    pub fn logical_regions(&self) -> &HashSet<RegionId> {
        &self.logical_regions
    }

    /// Returns a reference to the physical columns.
    pub fn physical_columns(&self) -> &HashMap<String, ColumnMetadata> {
        &self.physical_columns
    }

    /// Returns a cheap snapshot of the physical columns that stays valid
    /// after releasing the state lock.
    pub fn physical_columns_snapshot(&self) -> Arc<HashMap<String, ColumnMetadata>> {
        self.physical_columns.clone()
    }

    /// Returns the physical fields from the same state snapshot as the column map.
    pub fn physical_fields_snapshot(&self) -> Arc<Vec<ColumnMetadata>> {
        self.physical_fields.clone()
    }

    /// Returns the cached name of the time index column.
    pub fn time_index_column_name(&self) -> &str {
        &self.time_index_column_name
    }

    /// Returns a reference to the physical region options.
    pub fn options(&self) -> &PhysicalRegionOptions {
        &self.options
    }

    /// Removes a logical region id from the physical region state.
    /// Returns true if the logical region id was present.
    pub fn remove_logical_region(&mut self, logical_region_id: RegionId) -> bool {
        self.logical_regions.remove(&logical_region_id)
    }
}

/// Internal states of metric engine
#[derive(Default)]
pub(crate) struct MetricEngineState {
    /// States of the opened physical regions, counted by [`PHYSICAL_REGION_COUNT`] as they are
    /// added and removed.
    physical_regions: HashMap<RegionId, PhysicalRegionState>,
    /// Mapping from opened logical region id to physical region id, counted by
    /// [`LOGICAL_REGION_COUNT`] as they are added and removed.
    logical_regions: HashMap<RegionId, RegionId>,
    /// Cache for the column metadata of logical regions.
    /// The column order is the same with the order in the metadata, which is
    /// alphabetically ordered on column name.
    logical_columns: HashMap<RegionId, LogicalColumns>,
}

impl MetricEngineState {
    pub fn add_physical_region(
        &mut self,
        physical_region_id: RegionId,
        physical_columns: HashMap<String, ColumnMetadata>,
        primary_key_encoding: PrimaryKeyEncoding,
        options: PhysicalRegionOptions,
        time_index_unit: TimeUnit,
    ) {
        let physical_region_id = to_data_region_id(physical_region_id);
        let previous = self.physical_regions.insert(
            physical_region_id,
            PhysicalRegionState::new(
                physical_columns,
                primary_key_encoding,
                options,
                time_index_unit,
            ),
        );
        if previous.is_none() {
            PHYSICAL_REGION_COUNT.inc();
        }
    }

    /// # Panic
    /// if the physical region does not exist
    pub fn add_physical_columns(
        &mut self,
        physical_region_id: RegionId,
        physical_columns: impl IntoIterator<Item = (String, ColumnMetadata)>,
    ) {
        let physical_region_id = to_data_region_id(physical_region_id);
        let state = self.physical_regions.get_mut(&physical_region_id).unwrap();
        for (col, meta) in physical_columns {
            // The time index is fixed at region creation and alter cannot add
            // a new one; keep the cached name in sync defensively.
            debug_assert_ne!(
                meta.semantic_type,
                SemanticType::Timestamp,
                "unexpected time index column {col} added to an existing physical region"
            );
            let field = (meta.semantic_type == SemanticType::Field).then(|| meta.clone());
            if let Some(old) = Arc::make_mut(&mut state.physical_columns).insert(col, meta)
                && old.semantic_type == SemanticType::Field
            {
                Arc::make_mut(&mut state.physical_fields)
                    .retain(|f| f.column_schema.name != old.column_schema.name);
            }
            if let Some(field) = field {
                Arc::make_mut(&mut state.physical_fields).push(field);
            }
        }
    }

    /// # Panic
    /// if the physical region does not exist
    pub fn add_logical_regions(
        &mut self,
        physical_region_id: RegionId,
        logical_region_ids: impl IntoIterator<Item = RegionId>,
    ) {
        let physical_region_id = to_data_region_id(physical_region_id);
        let state = self.physical_regions.get_mut(&physical_region_id).unwrap();
        let previous_len = self.logical_regions.len();
        for logical_region_id in logical_region_ids {
            state.logical_regions.insert(logical_region_id);
            self.logical_regions
                .insert(logical_region_id, physical_region_id);
        }
        LOGICAL_REGION_COUNT.add((self.logical_regions.len() - previous_len) as i64);
    }

    pub fn invalid_logical_regions_cache(
        &mut self,
        logical_region_ids: impl IntoIterator<Item = RegionId>,
    ) {
        for logical_region_id in logical_region_ids {
            self.logical_columns.remove(&logical_region_id);
        }
    }

    /// Replace the logical columns of the logical region with given columns.
    pub fn set_logical_columns(&mut self, logical_region_id: RegionId, columns: LogicalColumns) {
        self.logical_columns.insert(logical_region_id, columns);
    }

    pub fn get_physical_region_id(&self, logical_region_id: RegionId) -> Option<RegionId> {
        self.logical_regions.get(&logical_region_id).copied()
    }

    pub fn logical_columns(&self) -> &HashMap<RegionId, LogicalColumns> {
        &self.logical_columns
    }

    pub fn physical_region_states(&self) -> &HashMap<RegionId, PhysicalRegionState> {
        &self.physical_regions
    }

    /// Returns the cached column metadata encoding of the physical region if it
    /// matches the immutable metadata snapshot.
    pub fn cached_physical_columns_encoding(
        &self,
        physical_region_id: RegionId,
        metadata: &RegionMetadataRef,
    ) -> Option<Arc<Vec<u8>>> {
        self.physical_regions
            .get(&to_data_region_id(physical_region_id))?
            .physical_columns_encoding
            .as_ref()?
            .get(metadata)
    }

    /// Caches the column metadata encoding of the active physical region. Does
    /// nothing if the physical region is no longer active or the cache already
    /// holds an encoding from a newer live metadata snapshot.
    pub fn cache_physical_columns_encoding(
        &mut self,
        physical_region_id: RegionId,
        metadata: &RegionMetadataRef,
        encoded: Arc<Vec<u8>>,
    ) {
        if let Some(state) = self
            .physical_regions
            .get_mut(&to_data_region_id(physical_region_id))
            && !state
                .physical_columns_encoding
                .as_ref()
                .is_some_and(|cache| cache.is_newer_than(metadata))
        {
            state.physical_columns_encoding =
                Some(PhysicalColumnsEncodingCache::new(metadata, encoded));
        }
    }

    pub fn exist_physical_region(&self, physical_region_id: RegionId) -> bool {
        self.physical_regions.contains_key(&physical_region_id)
    }

    pub fn physical_region_time_index_unit(
        &self,
        physical_region_id: RegionId,
    ) -> Option<TimeUnit> {
        self.physical_regions
            .get(&physical_region_id)
            .map(|state| state.time_index_unit)
    }

    pub fn get_primary_key_encoding(
        &self,
        physical_region_id: RegionId,
    ) -> Option<PrimaryKeyEncoding> {
        self.physical_regions
            .get(&physical_region_id)
            .map(|state| state.primary_key_encoding)
    }

    pub fn logical_regions(&self) -> &HashMap<RegionId, RegionId> {
        &self.logical_regions
    }

    /// Remove all data that are related to the physical region id.
    pub fn remove_physical_region(&mut self, physical_region_id: RegionId) -> Result<()> {
        let physical_region_id = to_data_region_id(physical_region_id);

        let logical_regions = &self
            .physical_regions
            .get(&physical_region_id)
            .context(PhysicalRegionNotFoundSnafu {
                region_id: physical_region_id,
            })?
            .logical_regions;

        let previous_len = self.logical_regions.len();
        for logical_region in logical_regions {
            self.logical_regions.remove(logical_region);
            self.logical_columns.remove(logical_region);
        }
        LOGICAL_REGION_COUNT.sub((previous_len - self.logical_regions.len()) as i64);
        self.physical_regions.remove(&physical_region_id);
        PHYSICAL_REGION_COUNT.dec();
        Ok(())
    }

    /// Remove all data that are related to the logical region id.
    pub fn remove_logical_region(&mut self, logical_region_id: RegionId) -> Result<()> {
        let physical_region_id = self.logical_regions.remove(&logical_region_id).context(
            PhysicalRegionNotFoundSnafu {
                region_id: logical_region_id,
            },
        )?;
        LOGICAL_REGION_COUNT.dec();

        self.physical_regions
            .get_mut(&physical_region_id)
            .unwrap() // Safety: physical_region_id is got from physical_regions
            .remove_logical_region(logical_region_id);

        self.logical_columns.remove(&logical_region_id);

        Ok(())
    }

    pub fn is_logical_region_exist(&self, logical_region_id: RegionId) -> bool {
        self.logical_regions().contains_key(&logical_region_id)
    }
}
