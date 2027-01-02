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

use std::sync::Arc;

use common_telemetry::{debug, info};
use snafu::ensure;
use store_api::metric_engine_consts::is_metric_engine;
use store_api::storage::{RegionNumber, TableId};

use crate::ddl::TableMetadata;
use crate::ddl::allocator::region_routes::RegionRoutesAllocatorRef;
use crate::ddl::allocator::resource_id::ResourceIdAllocatorRef;
use crate::ddl::allocator::wal_options::WalOptionsAllocatorRef;
use crate::error::{Result, UnexpectedSnafu, UnsupportedSnafu};
use crate::key::table_route::PhysicalTableRouteValue;
use crate::peer::{NoopPeerAllocator, PeerAllocContext, PeerAllocatorRef};
use crate::rpc::ddl::CreateTableTask;
use crate::wal_provider::RegionWalOptions;

pub type TableMetadataAllocatorRef = Arc<TableMetadataAllocator>;

#[derive(Clone)]
pub struct TableMetadataAllocator {
    table_id_allocator: ResourceIdAllocatorRef,
    wal_options_allocator: WalOptionsAllocatorRef,
    region_routes_allocator: RegionRoutesAllocatorRef,
}

impl TableMetadataAllocator {
    pub fn new(
        table_id_allocator: ResourceIdAllocatorRef,
        wal_options_allocator: WalOptionsAllocatorRef,
    ) -> Self {
        Self::with_peer_allocator(
            table_id_allocator,
            wal_options_allocator,
            Arc::new(NoopPeerAllocator),
        )
    }

    pub fn with_peer_allocator(
        table_id_allocator: ResourceIdAllocatorRef,
        wal_options_allocator: WalOptionsAllocatorRef,
        peer_allocator: PeerAllocatorRef,
    ) -> Self {
        Self {
            table_id_allocator,
            wal_options_allocator,
            region_routes_allocator: Arc::new(peer_allocator) as _,
        }
    }

    pub(crate) async fn allocate_table_id(
        &self,
        table_id: &Option<api::v1::TableId>,
    ) -> Result<TableId> {
        let table_id = if let Some(table_id) = table_id {
            let table_id = table_id.id;

            ensure!(
                !self
                    .table_id_allocator
                    .min_max()
                    .await
                    .contains(&(table_id as u64)),
                UnsupportedSnafu {
                    operation: format!(
                        "create table by id {} that is reserved in this node",
                        table_id
                    )
                }
            );

            info!(
                "Received explicitly allocated table id {}, will use it directly.",
                table_id
            );

            table_id
        } else {
            let table_id = self.table_id_allocator.next().await?;
            Self::to_table_id(table_id)?
        };
        Ok(table_id)
    }

    /// Allocates exactly `count` table IDs in ascending order.
    ///
    /// Returns an `Unexpected` error if the allocator returns a different count or an ID
    /// that exceeds the `u32` range of [`TableId`].
    pub(crate) async fn allocate_table_ids(&self, count: usize) -> Result<Vec<TableId>> {
        let ids = self.table_id_allocator.next_batch(count).await?;
        ensure!(
            ids.len() == count,
            UnexpectedSnafu {
                err_msg: format!(
                    "Expected {count} table IDs from allocator, got {}",
                    ids.len()
                )
            }
        );
        ids.into_iter().map(Self::to_table_id).collect()
    }

    /// Converts an allocated ID to a table ID, rejecting values outside the `u32` domain.
    fn to_table_id(id: u64) -> Result<TableId> {
        u32::try_from(id).map_err(|_| {
            UnexpectedSnafu {
                err_msg: format!("Allocated table ID {id} exceeds u32::MAX"),
            }
            .build()
        })
    }

    async fn create_wal_options(
        &self,
        region_numbers: &[RegionNumber],
        skip_wal: bool,
    ) -> Result<RegionWalOptions> {
        self.wal_options_allocator
            .allocate(region_numbers, skip_wal)
            .await
    }

    async fn create_table_route(
        &self,
        table_id: TableId,
        partition_exprs: &[&str],
        alloc_context: &PeerAllocContext,
    ) -> Result<PhysicalTableRouteValue> {
        let region_number_and_partition_exprs = partition_exprs
            .iter()
            .enumerate()
            .map(|(i, partition)| (i as u32, *partition))
            .collect::<Vec<_>>();
        let region_routes = self
            .region_routes_allocator
            .allocate(table_id, &region_number_and_partition_exprs, alloc_context)
            .await?;

        Ok(PhysicalTableRouteValue::new(region_routes))
    }

    /// Create VIEW metadata
    pub async fn create_view(&self, table_id: &Option<api::v1::TableId>) -> Result<TableMetadata> {
        let table_id = self.allocate_table_id(table_id).await?;

        Ok(TableMetadata {
            table_id,
            ..Default::default()
        })
    }

    pub async fn create(&self, task: &CreateTableTask) -> Result<TableMetadata> {
        self.create_with_context(task, &PeerAllocContext::default())
            .await
    }

    pub async fn create_with_context(
        &self,
        task: &CreateTableTask,
        alloc_context: &PeerAllocContext,
    ) -> Result<TableMetadata> {
        let table_id = self.allocate_table_id(&task.create_table.table_id).await?;
        let partition_exprs = task
            .partitions
            .iter()
            .map(|p| p.expression.as_str())
            .collect::<Vec<_>>();
        let table_route = self
            .create_table_route(table_id, &partition_exprs, alloc_context)
            .await?;
        let region_numbers = table_route
            .region_routes
            .iter()
            .map(|route| route.region.id.region_number())
            .collect::<Vec<_>>();
        // A metric physical table always gets a WAL, as its metadata region writes to it. The data
        // region still skips the WAL through its own `skip_wal` option.
        let table_info = &task.table_info;
        let skip_wal = table_info.meta.options.skip_wal
            && !(is_metric_engine(&table_info.meta.engine) && table_info.is_physical_table());
        let region_wal_options = self.create_wal_options(&region_numbers, skip_wal).await?;

        debug!(
            "Allocated region wal options {:?} for table {}",
            region_wal_options, table_id
        );

        Ok(TableMetadata {
            table_id,
            table_route,
            region_wal_options,
        })
    }

    /// Returns the table id allocator.
    pub fn table_id_allocator(&self) -> ResourceIdAllocatorRef {
        self.table_id_allocator.clone()
    }

    /// Returns the wal options allocator.
    pub fn wal_options_allocator(&self) -> WalOptionsAllocatorRef {
        self.wal_options_allocator.clone()
    }

    /// Returns the region routes allocator.
    pub fn region_routes_allocator(&self) -> RegionRoutesAllocatorRef {
        self.region_routes_allocator.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::ops::Range;

    use common_wal::options::WalOptions;
    use store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY;

    use super::*;
    use crate::ddl::allocator::resource_id::ResourceIdAllocator;
    use crate::ddl::test_util::create_table::test_create_table_task;
    use crate::ddl::test_util::test_create_physical_table_task;
    use crate::error::Error;
    use crate::kv_backend::memory::MemoryKvBackend;
    use crate::sequence::SequenceBuilder;
    use crate::wal_provider::WalProvider;

    fn skip_wal(mut task: CreateTableTask, physical: bool) -> CreateTableTask {
        let options = &mut task.table_info.meta.options;
        options.skip_wal = true;
        if physical {
            options
                .extra_options
                .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new());
        } else {
            options.extra_options.remove(PHYSICAL_TABLE_METADATA_KEY);
        }
        task
    }

    #[tokio::test]
    async fn test_allocate_table_ids_checks_u32_max_boundary() {
        let allocator = TableMetadataAllocator::new(
            Arc::new(
                SequenceBuilder::new("table_ids", Arc::new(MemoryKvBackend::new()))
                    .initial(u64::from(u32::MAX))
                    .step(10)
                    .build(),
            ),
            Arc::new(WalProvider::RaftEngine),
        );
        assert_eq!(
            vec![u32::MAX],
            allocator.allocate_table_ids(1).await.unwrap()
        );
        assert_matches!(
            allocator.allocate_table_ids(1).await.unwrap_err(),
            Error::Unexpected { .. }
        );
        assert_matches!(
            allocator.allocate_table_id(&None).await.unwrap_err(),
            Error::Unexpected { .. }
        );
    }

    struct ShortBatchAllocator;

    #[async_trait::async_trait]
    impl ResourceIdAllocator for ShortBatchAllocator {
        async fn next(&self) -> Result<u64> {
            unreachable!("next_batch is overridden")
        }

        async fn next_batch(&self, count: usize) -> Result<Vec<u64>> {
            Ok((0..count.saturating_sub(1) as u64).collect())
        }

        async fn peek(&self) -> Result<u64> {
            unreachable!("peek is not used")
        }

        async fn jump_to(&self, _next: u64) -> Result<()> {
            unreachable!("jump_to is not used")
        }

        async fn min_max(&self) -> Range<u64> {
            0..u64::MAX
        }
    }

    #[tokio::test]
    async fn test_allocate_table_ids_rejects_short_batch() {
        let allocator = TableMetadataAllocator::new(
            Arc::new(ShortBatchAllocator),
            Arc::new(WalProvider::RaftEngine),
        );
        assert!(allocator.allocate_table_ids(0).await.unwrap().is_empty());
        assert_matches!(
            allocator.allocate_table_ids(2).await.unwrap_err(),
            Error::Unexpected { .. }
        );
    }

    /// The metadata region of a metric physical table needs a WAL even if the rows skip it.
    #[tokio::test]
    async fn test_wal_options_of_skip_wal_tables() {
        let allocator = TableMetadataAllocator::new(
            // The table ids of the tasks must be out of the sequence's range.
            Arc::new(
                SequenceBuilder::new("test", Arc::new(MemoryKvBackend::new()))
                    .initial(2048)
                    .build(),
            ),
            Arc::new(WalProvider::RaftEngine),
        );
        for (case, task, expected) in [
            (
                "metric physical table",
                skip_wal(test_create_physical_table_task("phy"), true),
                WalOptions::RaftEngine,
            ),
            (
                "metric table without the physical table option",
                skip_wal(test_create_physical_table_task("metric"), false),
                WalOptions::Noop,
            ),
            (
                "mito table",
                skip_wal(test_create_table_task("mito", 1024), false),
                WalOptions::Noop,
            ),
            (
                "mito table with the physical table option",
                skip_wal(test_create_table_task("mito_physical", 1025), true),
                WalOptions::Noop,
            ),
        ] {
            let metadata = allocator.create(&task).await.unwrap();
            assert_eq!(
                RegionWalOptions::from([(0, expected)]),
                metadata.region_wal_options,
                "{case}"
            );
        }
    }
}
