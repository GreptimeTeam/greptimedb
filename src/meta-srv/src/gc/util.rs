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

use std::collections::BTreeSet;

use common_meta::key::table_route::PhysicalTableRouteValue;
use common_telemetry::warn;
use store_api::storage::RegionId;
use table::metadata::TableId;

use crate::error::{self, Result};
use crate::gc::ctx::SchedulerCtx;
use crate::gc::{Peer2Regions, Region2Peers};

/// Builds the error rejecting GC for regions of a logical table.
pub(crate) fn logical_table_gc_error(
    table_id: TableId,
    physical_table_id: TableId,
) -> error::Error {
    error::InvalidArgumentsSnafu {
        err_msg: format!(
            "Cannot GC regions of logical table {table_id}: its regions belong to physical table {physical_table_id}"
        ),
    }
    .build()
}

/// Rejects region table IDs that resolve to a different physical table.
pub(crate) fn ensure_physical_table_id(
    table_id: TableId,
    physical_table_id: TableId,
) -> Result<()> {
    if table_id != physical_table_id {
        return Err(logical_table_gc_error(table_id, physical_table_id));
    }
    Ok(())
}

/// Validates that every region belongs to a physical table before GC submission.
pub(crate) async fn validate_physical_regions(
    ctx: &dyn SchedulerCtx,
    region_ids: &[RegionId],
) -> Result<()> {
    let table_ids: BTreeSet<TableId> = region_ids.iter().map(|region| region.table_id()).collect();
    for table_id in table_ids {
        let (physical_table_id, _) = ctx.get_table_route(table_id).await?;
        ensure_physical_table_id(table_id, physical_table_id)?;
    }
    Ok(())
}

pub fn table_route_to_region(
    table_route: &PhysicalTableRouteValue,
    table_regions: &[RegionId],
    region_to_peer: &mut Region2Peers,
    peer_to_regions: &mut Peer2Regions,
) {
    for &region_id in table_regions {
        let mut found = false;

        // Find the region in the table route
        for region_route in &table_route.region_routes {
            if region_route.region.id == region_id
                && let Some(leader_peer) = &region_route.leader_peer
            {
                region_to_peer.insert(
                    region_id,
                    (leader_peer.clone(), region_route.follower_peers.clone()),
                );
                peer_to_regions
                    .entry(leader_peer.clone())
                    .or_default()
                    .insert(region_id);
                found = true;
                break;
            }
        }

        if !found {
            warn!(
                "Failed to find region {} in table route or no leader peer found",
                region_id,
            );
        }
    }
}
