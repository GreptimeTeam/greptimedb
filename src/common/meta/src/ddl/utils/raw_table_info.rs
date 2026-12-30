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

use std::collections::HashMap;
use std::sync::Arc;

use api::v1::SemanticType;
use common_telemetry::debug;
use common_telemetry::tracing::warn;
use datatypes::schema::Schema;
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::is_metric_engine_internal_column;
use table::metadata::TableInfo;

use crate::reconciliation::utils::{columns_in_table_order, keep_stored_comment, next_column_id};

/// Generate the new physical table info.
pub(crate) fn build_new_physical_table_info(
    mut table_info: TableInfo,
    physical_columns: &[ColumnMetadata],
) -> TableInfo {
    debug!(
        "building new physical table info for table: {}, table_id: {}",
        table_info.name, table_info.ident.table_id
    );
    let schema = &table_info.meta.schema;
    let by_name = physical_columns
        .iter()
        .map(|c| (c.column_schema.name.as_str(), c))
        .collect();
    let ordered = columns_in_table_order(schema, physical_columns, &by_name);
    let primary_key_indices = &mut table_info.meta.primary_key_indices;
    let value_indices = &mut table_info.meta.value_indices;
    value_indices.clear();
    let column_ids = &mut table_info.meta.column_ids;
    let stored_column_ids = std::mem::take(column_ids);

    let mut columns = Vec::with_capacity(physical_columns.len());
    for (idx, col) in ordered.into_iter().enumerate() {
        match col.semantic_type {
            SemanticType::Tag => {
                // push new primary key to the end.
                if !schema.contains_column(&col.column_schema.name) {
                    primary_key_indices.push(idx);
                }
            }
            SemanticType::Field => value_indices.push(idx),
            SemanticType::Timestamp => {
                value_indices.push(idx);
            }
        }

        let mut column_schema = col.column_schema.clone();
        keep_stored_comment(
            &mut column_schema,
            col.column_id,
            schema,
            &stored_column_ids,
        );
        columns.push(column_schema);
        column_ids.push(col.column_id);
    }

    table_info.meta.next_column_id = table_info
        .meta
        .next_column_id
        .max(next_column_id(column_ids.iter().copied()));
    table_info.meta.schema = Arc::new(Schema::new_with_version(
        columns,
        table_info.meta.schema.version(),
    ));
    table_info
}

/// Appends region-owned identity columns without making declared Parquet tags nullable.
pub(crate) fn append_metric_internal_columns(
    table_info: &mut TableInfo,
    physical_columns: &[ColumnMetadata],
) {
    let meta = &mut table_info.meta;
    let mut columns = meta.schema.column_schemas().to_vec();
    for column in physical_columns {
        let name = &column.column_schema.name;
        if is_metric_engine_internal_column(name) && !meta.schema.contains_column(name) {
            meta.primary_key_indices.push(columns.len());
            columns.push(column.column_schema.clone());
        }
    }
    meta.schema = Arc::new(Schema::new_with_version(columns, meta.schema.version()));
}

/// Updates the column IDs in the table info based on the provided column metadata.
///
/// Every column in `table_info.meta.schema` must be present in `column_metadatas`.
/// Extra columns that exist only in region metadata (such as engine-internal columns
/// not visible in the table schema) are ignored. If any schema column is missing from
/// `column_metadatas`, a warning is logged and `table_info` remains unchanged.
pub(crate) fn update_table_info_column_ids(
    table_info: &mut TableInfo,
    column_metadatas: &[ColumnMetadata],
) {
    let name_to_id = column_metadatas
        .iter()
        .map(|c| (c.column_schema.name.as_str(), c.column_id))
        .collect::<HashMap<_, _>>();

    let schema = table_info.meta.schema.column_schemas();
    let mut column_ids = Vec::with_capacity(schema.len());
    for column_schema in schema {
        let Some(id) = name_to_id.get(column_schema.name.as_str()) else {
            let mut table_column_names = schema.iter().map(|c| c.name.as_str()).collect::<Vec<_>>();
            table_column_names.sort_unstable();
            let mut column_names = column_metadatas
                .iter()
                .map(|c| c.column_schema.name.as_str())
                .collect::<Vec<_>>();
            column_names.sort_unstable();
            warn!(
                "Column metadata is missing schema columns for table {}, table_id: {}, column in table: {:?}, column in metadata: {:?}",
                table_info.name, table_info.ident.table_id, table_column_names, column_names,
            );
            return;
        };
        column_ids.push(*id);
    }

    table_info.meta.column_ids = column_ids;
}

#[cfg(test)]
mod tests {
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{COMMENT_KEY, ColumnSchema};
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
    };
    use store_api::storage::consts::ReservedColumnId;

    use super::*;
    use crate::ddl::test_util::test_create_physical_table_task;

    fn set_comment(column_schema: &mut ColumnSchema, comment: &str) {
        column_schema
            .mut_metadata()
            .insert(COMMENT_KEY.to_string(), comment.to_string());
    }

    /// Builds a physical table with `host` and `az`, then stores `comment` on `host`.
    fn table_with_host_comment(comment: Option<&str>) -> TableInfo {
        let mut table = build_new_physical_table_info(
            test_create_physical_table_task("phy").table_info,
            &crate::ddl::test_util::test_column_metadatas(&["host", "az"]),
        );
        let mut columns = table.meta.schema.column_schemas().to_vec();
        let index = table.meta.schema.column_index_by_name("host").unwrap();
        if let Some(comment) = comment {
            set_comment(&mut columns[index], comment);
        }
        table.meta.schema = Arc::new(Schema::new_with_version(
            columns,
            table.meta.schema.version(),
        ));
        table
    }

    fn comment_of<'a>(table: &'a TableInfo, name: &str) -> Option<&'a str> {
        table
            .meta
            .schema
            .column_schema_by_name(name)
            .unwrap()
            .column_comment()
            .map(String::as_str)
    }

    /// Region columns where `host` carries `host_comment` and the new `dc` has one too.
    fn region_columns(host_comment: Option<&str>) -> Vec<ColumnMetadata> {
        let mut columns = crate::ddl::test_util::test_column_metadatas(&["host", "az", "dc"]);
        for column in &mut columns {
            match column.column_schema.name.as_str() {
                "host" => {
                    if let Some(comment) = host_comment {
                        set_comment(&mut column.column_schema, comment);
                    }
                }
                "dc" => set_comment(&mut column.column_schema, "from region"),
                _ => {}
            }
        }
        columns
    }

    #[test]
    fn test_build_new_physical_table_info_keeps_stored_comment() {
        for region_comment in [None, Some("stale")] {
            let table = table_with_host_comment(Some("stored"));
            let updated = build_new_physical_table_info(table, &region_columns(region_comment));
            assert_eq!(comment_of(&updated, "host"), Some("stored"));
            assert_eq!(comment_of(&updated, "dc"), Some("from region"));
        }
    }

    #[test]
    fn test_build_new_physical_table_info_keeps_stored_no_comment() {
        let table = table_with_host_comment(None);
        let updated = build_new_physical_table_info(table, &region_columns(Some("stale")));
        assert_eq!(comment_of(&updated, "host"), None);
        assert_eq!(comment_of(&updated, "dc"), Some("from region"));
    }

    #[test]
    fn test_logical_alter_after_reconcile_preserves_keys() {
        let mut table = test_create_physical_table_task("phy").table_info;
        let columns = crate::ddl::test_util::test_column_metadatas(&["host", "az"]);
        table = build_new_physical_table_info(table, &columns);
        table.meta.primary_key_indices = vec![2, 3, 4, 5];
        table.meta.partition_key_indices = vec![4];
        table.meta.next_column_id = 8;

        let mut reordered = crate::ddl::test_util::test_column_metadatas(&["host", "az", "dc"]);
        reordered.swap(2, 4);
        reordered[6].column_id = 8;
        let updated = build_new_physical_table_info(table, &reordered);
        assert_eq!(
            updated.meta.partition_column_names().collect::<Vec<_>>(),
            ["host"]
        );
        assert_eq!(
            updated.meta.row_key_column_names().collect::<Vec<_>>(),
            [
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                DATA_SCHEMA_TSID_COLUMN_NAME,
                "host",
                "az",
                "dc"
            ]
        );
        assert_eq!(updated.meta.next_column_id, 9);
    }

    #[test]
    fn test_update_table_info_column_ids_ignores_extra_region_columns() {
        let mut table_info = test_create_physical_table_task("phy").table_info;
        assert!(table_info.meta.column_ids.is_empty());

        let column_metadatas = vec![
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 10,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "value",
                    ConcreteDataType::float64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Field,
                column_id: 20,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    ConcreteDataType::uint32_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::table_id(),
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    DATA_SCHEMA_TSID_COLUMN_NAME,
                    ConcreteDataType::uint64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::tsid(),
            },
        ];

        update_table_info_column_ids(&mut table_info, &column_metadatas);
        assert_eq!(table_info.meta.column_ids, vec![10, 20]);
    }

    #[test]
    fn test_update_table_info_column_ids_keeps_unchanged_when_schema_column_missing() {
        let mut table_info = test_create_physical_table_task("phy").table_info;
        table_info.meta.column_ids = vec![0, 1];

        let column_metadatas = vec![ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 10,
        }];

        update_table_info_column_ids(&mut table_info, &column_metadatas);
        assert_eq!(table_info.meta.column_ids, vec![0, 1]);
    }
}
