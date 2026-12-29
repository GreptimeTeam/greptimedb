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

use std::collections::HashSet;
use std::sync::Arc;

use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, Schema};
use snafu::{OptionExt, ensure};
use store_api::metric_engine_consts::{is_metric_engine, is_metric_engine_internal_column};

use crate::ddl::create_logical_tables::CreateLogicalTablesProcedure;
use crate::error::{NextSequenceSnafu, Result};
use crate::key::table_info::TableInfoValue;
use crate::rpc::router::RegionRoute;

impl CreateLogicalTablesProcedure {
    pub(crate) async fn fill_physical_table_info(
        &mut self,
    ) -> Result<(TableInfoValue, Vec<RegionRoute>)> {
        let (_, route) = self
            .context
            .table_metadata_manager
            .table_route_manager()
            .get_physical_table_route(self.data.physical_table_id)
            .await?;
        self.data.physical_region_numbers = route
            .region_routes
            .iter()
            .map(|r| r.region.id.region_number())
            .collect();

        // Extract partition column names from the physical table
        let physical_table_info = self
            .context
            .table_metadata_manager
            .table_info_manager()
            .get(self.data.physical_table_id)
            .await?
            .with_context(|| crate::error::TableInfoNotFoundSnafu {
                table: format!("physical table {}", self.data.physical_table_id),
            })?;

        let table = &physical_table_info.table_info;
        ensure!(
            is_metric_engine(&table.meta.engine) && table.is_physical_table(),
            crate::error::CreateLogicalTablesInvalidArgumentsSnafu {
                err_msg: format!(
                    "Expected a physical metric table, got {}",
                    table.table_ref()
                ),
            }
        );
        self.data.physical_partition_columns = physical_table_info
            .table_info
            .meta
            .partition_column_names()
            .cloned()
            .collect();

        Ok((physical_table_info.into_inner(), route.region_routes))
    }

    pub(crate) fn merge_partition_columns_into_logical_tables(&mut self) -> Result<()> {
        let partition_columns = &self.data.physical_partition_columns;

        // Skip if no partition columns to add
        if partition_columns.is_empty() {
            return Ok(());
        }

        for task in &mut self.data.tasks {
            // Get existing column names in the logical table
            let column_schemas = task.table_info.meta.schema.column_schemas();
            let existing_column_names: HashSet<_> =
                column_schemas.iter().map(|c| &c.name).collect();

            let mut new_columns = Vec::new();
            let mut new_primary_key_indices = task.table_info.meta.primary_key_indices.clone();

            // Add missing partition columns
            for partition_column in partition_columns {
                // The engine owns its identity columns: they are derived from the logical
                // table at write time, so a logical schema must never declare them. Older
                // procedures may have persisted an unfiltered partition column list, hence
                // filtering here rather than only while collecting it.
                if is_metric_engine_internal_column(partition_column) {
                    continue;
                }

                if !existing_column_names.contains(partition_column) {
                    let new_column_index = column_schemas.len() + new_columns.len();

                    // Create new column schema for the partition column
                    let column_schema = ColumnSchema::new(
                        partition_column.clone(),
                        ConcreteDataType::string_datatype(),
                        true,
                    );
                    new_columns.push(column_schema);

                    // Add to primary key indices (partition columns are part of primary key)
                    new_primary_key_indices.push(new_column_index);
                }
            }

            // If we added new columns, update the table info
            if !new_columns.is_empty() {
                let mut updated_columns = column_schemas.to_vec();
                updated_columns.extend(new_columns);

                // Create new schema with updated columns
                let new_schema = Arc::new(Schema::new(updated_columns));

                // Update the table info
                task.table_info.meta.schema = new_schema;
                task.table_info.meta.primary_key_indices = new_primary_key_indices;
            }
        }

        Ok(())
    }

    pub(crate) async fn allocate_table_ids(&mut self) -> Result<()> {
        let allocator = &self.context.table_metadata_allocator;
        let mut unassigned = Vec::new();
        for (task, existing) in self
            .data
            .tasks
            .iter_mut()
            .zip(&self.data.table_ids_already_exists)
        {
            if let Some(id) = existing {
                task.set_table_id(*id);
            } else if task.create_table.table_id.is_some() {
                let id = allocator
                    .allocate_table_id(&task.create_table.table_id)
                    .await?;
                task.set_table_id(id);
            } else {
                unassigned.push(task);
            }
        }
        let ids = allocator
            .table_id_allocator()
            .next_batch(unassigned.len())
            .await?;
        ensure!(
            ids.len() == unassigned.len() && ids.iter().all(|id| *id <= u32::MAX as u64),
            NextSequenceSnafu {
                err_msg: "invalid logical table ID allocation"
            }
        );
        for (task, id) in unassigned.into_iter().zip(ids) {
            task.set_table_id(id as u32);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ddl::test_util::test_create_logical_table_task;
    use crate::test_util::{MockDatanodeManager, new_ddl_context};

    #[tokio::test]
    async fn batch_allocates_only_missing_table_ids_in_task_order() {
        let context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
        let mut tasks = ["a", "existing", "explicit", "b"].map(test_create_logical_table_task);
        tasks[2].create_table.table_id = Some(api::v1::TableId { id: 42 });
        let mut procedure = CreateLogicalTablesProcedure::new(tasks.into(), 8192, context);
        procedure.data.table_ids_already_exists = vec![None, Some(9999), None, None];
        procedure.allocate_table_ids().await.unwrap();
        let ids = procedure
            .data
            .tasks
            .iter()
            .map(|t| t.table_info.ident.table_id)
            .collect::<Vec<_>>();
        assert_eq!(ids, [1024, 9999, 42, 1025]);
    }
}
