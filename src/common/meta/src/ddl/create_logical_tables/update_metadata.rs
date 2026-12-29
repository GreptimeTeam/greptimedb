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

use std::ops::Deref;

use common_telemetry::{info, warn};
use itertools::Itertools;
use snafu::OptionExt;
use table::metadata::TableId;
use table::table_name::TableName;

use crate::cache_invalidator::Context;
use crate::ddl::create_logical_tables::CreateLogicalTablesProcedure;
use crate::ddl::utils::raw_table_info;
use crate::error::{Result, TableInfoNotFoundSnafu};
use crate::instruction::CacheIdent;

impl CreateLogicalTablesProcedure {
    pub(crate) async fn update_physical_table_metadata(&mut self) -> Result<Option<TableName>> {
        if self.data.physical_columns.is_empty() {
            warn!(
                "No physical columns found, leaving the physical table's schema unchanged when creating logical tables"
            );
            return Ok(None);
        }

        // Fetches old physical table's info
        let physical_table_info = self
            .context
            .table_metadata_manager
            .table_info_manager()
            .get(self.data.physical_table_id)
            .await?
            .with_context(|| TableInfoNotFoundSnafu {
                table: format!("table id - {}", self.data.physical_table_id),
            })?;

        // Generates new table info
        let raw_table_info = physical_table_info.deref().table_info.clone();

        let new_table_info = raw_table_info::build_new_physical_table_info(
            raw_table_info,
            &self.data.physical_columns,
        );

        let column_ids_verified = self.data.column_ids.has_mapping();
        let physical_table_name = physical_table_info.table_name();
        if new_table_info == physical_table_info.table_info
            && column_ids_verified == physical_table_info.column_ids_verified
        {
            // A catalog that changed since preparation may have been committed
            // by an earlier attempt that did not finish cache invalidation.
            let catalog_changed = self
                .data
                .physical_table_version
                .is_none_or(|version| version != physical_table_info.version());
            return Ok(catalog_changed.then_some(physical_table_name));
        }

        let mut value = physical_table_info.update(new_table_info);
        value.column_ids_verified = column_ids_verified;
        // Update physical table's metadata and we don't need to touch per-region settings.
        self.context
            .table_metadata_manager
            .update_table_info_value(&physical_table_info, None, value)
            .await?;

        Ok(Some(physical_table_name))
    }

    /// Invalidates the physical table cache even if a later logical metadata write failed.
    pub(crate) async fn invalidate_physical_table_cache(
        &self,
        physical_table_name: TableName,
    ) -> Result<()> {
        self.context
            .cache_invalidator
            .invalidate(
                &Context::default(),
                &[
                    CacheIdent::TableId(self.data.physical_table_id),
                    CacheIdent::TableName(physical_table_name),
                ],
            )
            .await
    }

    pub(crate) async fn create_logical_tables_metadata(&mut self) -> Result<Vec<TableId>> {
        let remaining_tasks = self.data.remaining_tasks();
        let num_tables = remaining_tasks.len();

        if num_tables > 0 {
            let chunk_size = self
                .context
                .table_metadata_manager
                .create_logical_tables_metadata_chunk_size()?;
            if num_tables > chunk_size {
                let chunks = remaining_tasks
                    .into_iter()
                    .chunks(chunk_size)
                    .into_iter()
                    .map(|chunk| chunk.collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                for chunk in chunks {
                    self.context
                        .table_metadata_manager
                        .create_logical_tables_metadata(chunk)
                        .await?;
                }
            } else {
                self.context
                    .table_metadata_manager
                    .create_logical_tables_metadata(remaining_tasks)
                    .await?;
            }
        }

        // The `table_id` MUST be collected after the [Prepare::Prepare],
        // ensures the all `table_id`s have been allocated.
        let table_ids = self
            .data
            .tasks
            .iter()
            .map(|task| task.table_info.ident.table_id)
            .collect::<Vec<_>>();

        info!(
            "Created {num_tables} tables {table_ids:?} metadata for physical table {}",
            self.data.physical_table_id
        );

        Ok(table_ids)
    }
}
