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

//! Partition rules shared by CREATE TABLE, CREATE TABLE LIKE and SHOW CREATE TABLE.

mod metric;

use std::collections::HashMap;

use api::helper::ColumnDataTypeWrapper;
use api::v1::CreateTableExpr;
use datatypes::prelude::ConcreteDataType;
use partition::expr::PartitionExpr;
use partition::manager::PartitionInfoWithVersion;
use partition::multi_dim::MultiDimPartitionRule;
use session::context::QueryContextRef;
use snafu::{ResultExt, ensure};
use sql::statements::create::Partitions;
use store_api::metric_engine_consts::METRIC_ENGINE_NAME;
use table::metadata::{TableInfo, TableInfoRef};

pub(crate) use self::metric::{catalog_columns, validate_logical_create};
use crate::error::{
    ColumnDataTypeSnafu, InvalidPartitionColumnsSnafu, InvalidPartitionSnafu, Result,
};
use crate::statement::ddl::{
    convert_one_expr, create_table_info, validate_new_table_partition_columns,
};

pub(crate) fn prepare_table_partitions(
    create: &mut CreateTableExpr,
    partitions: Option<Partitions>,
    ctx: &QueryContextRef,
) -> Result<(Vec<PartitionExpr>, TableInfo)> {
    if let Some(metric) = metric::expand(create, partitions.as_ref())? {
        return Ok((metric.expressions, create_table_info(create, metric.keys)?));
    }
    let (exprs, columns) = parse_partitions(create, partitions, ctx)?;
    validate_new_table_partition_columns(create, &columns)?;
    let table_info = create_table_info(create, columns)?;
    if table_info.meta.engine == METRIC_ENGINE_NAME
        && table_info.meta.options.is_narthex_physical_table()
    {
        ensure!(
            table_info.meta.partition_key_indices.is_empty(),
            InvalidPartitionColumnsSnafu {
                table: &create.table_name,
                reason: "Narthex does not support explicit partition columns",
            }
        );
    }
    Ok((exprs, table_info))
}

/// Parse partition statement [Partitions] into [PartitionExpr] and partition columns.
pub fn parse_partitions(
    create_table: &CreateTableExpr,
    partitions: Option<Partitions>,
    query_ctx: &QueryContextRef,
) -> Result<(Vec<PartitionExpr>, Vec<String>)> {
    // If partitions are not defined by user, use the timestamp column (which has to be existed) as
    // the partition column, and create only one partition.
    let partition_columns = find_partition_columns(&partitions)?;
    let partition_exprs =
        find_partition_entries(create_table, &partitions, &partition_columns, query_ctx)?;

    // Validates partition
    let exprs = partition_exprs.clone();
    MultiDimPartitionRule::try_new(partition_columns.clone(), vec![], exprs, true)
        .context(InvalidPartitionSnafu)?;

    Ok((partition_exprs, partition_columns))
}

pub(crate) fn create_partitions_stmt(
    table_info: &mut TableInfoRef,
    partitions: &[PartitionInfoWithVersion],
) -> Result<Option<Partitions>> {
    if partitions.is_empty() {
        return Ok(None);
    }

    if metric::restore_shorthand(table_info, partitions) {
        return Ok(None);
    }

    let column_list = table_info
        .meta
        .partition_column_names()
        .map(|name| name[..].into())
        .collect();

    let exprs = partitions
        .iter()
        .filter_map(|partition| {
            partition
                .partition_expr
                .as_ref()
                .map(|expr| expr.as_ref().to_parser_expr())
        })
        .collect();

    Ok(Some(Partitions { column_list, exprs }))
}

fn find_partition_columns(partitions: &Option<Partitions>) -> Result<Vec<String>> {
    let columns = if let Some(partitions) = partitions {
        partitions
            .column_list
            .iter()
            .map(|x| x.value.clone())
            .collect::<Vec<_>>()
    } else {
        vec![]
    };
    Ok(columns)
}

/// Parse [Partitions] into a group of partition entries.
///
/// Returns a list of [PartitionExpr], each of which defines a partition.
fn find_partition_entries(
    create_table: &CreateTableExpr,
    partitions: &Option<Partitions>,
    partition_columns: &[String],
    query_ctx: &QueryContextRef,
) -> Result<Vec<PartitionExpr>> {
    let Some(partitions) = partitions else {
        return Ok(vec![]);
    };

    // extract concrete data type of partition columns
    let column_name_and_type = partition_columns
        .iter()
        .map(|pc| {
            let column = create_table
                .column_defs
                .iter()
                .find(|c| &c.name == pc)
                // unwrap is safe here because we have checked that partition columns are defined
                .unwrap();
            let column_name = &column.name;
            let data_type =
                ColumnDataTypeWrapper::try_new(column.data_type, column.datatype_extension.clone())
                    .and_then(ConcreteDataType::try_from)
                    .context(ColumnDataTypeSnafu)?;
            Ok((column_name, data_type))
        })
        .collect::<Result<HashMap<_, _>>>()?;

    // Transform parser expr to partition expr
    let mut partition_exprs = Vec::with_capacity(partitions.exprs.len());
    for partition in &partitions.exprs {
        let partition_expr =
            convert_one_expr(partition, &column_name_and_type, &query_ctx.timezone())?;
        partition_exprs.push(partition_expr);
    }

    Ok(partition_exprs)
}
