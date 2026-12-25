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

//! CREATE and SHOW CREATE handling for physical metric table hash partitions.

use std::sync::Arc;

use api::v1::CreateTableExpr;
use common_function::scalars::{ICEBERG_HASH_MAX_BUCKETS, iceberg_hash_bounds};
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use datatypes::value::Value;
use partition::expr::{Operand, PartitionExpr};
use partition::function::IcebergHash;
use partition::manager::PartitionInfoWithVersion;
use partition::multi_dim::MultiDimPartitionRule;
use snafu::{ResultExt, ensure};
use sql::statements::create::Partitions;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, METRIC_ENGINE_NAME,
    PHYSICAL_TABLE_METADATA_KEY, is_metric_engine_internal_column,
};
use table::metadata::{TableInfo, TableInfoRef};
use table::requests::{
    METRIC_PARTITION_COLUMNS, METRIC_TABLE_PARTITIONS_KEY, REPARTITION_COLUMN_HINT_KEY,
};

use crate::error::{InvalidPartitionSnafu, InvalidSqlSnafu, NotSupportedSnafu, Result};

/// Partition count of a physical metric table created without partition settings.
const DEFAULT_METRIC_TABLE_PARTITIONS: u32 = 16;

const PHYSICAL_TABLE_REQUIRED: &str = "metric_table_partitions requires a physical metric table";

/// Generated routing expressions and the ordered keys stored in the catalog.
pub(crate) struct MetricPartitions {
    pub(crate) expressions: Vec<PartitionExpr>,
    pub(crate) keys: Vec<String>,
}

pub(crate) fn validate_logical_create(expr: &CreateTableExpr) -> Result<()> {
    ensure!(
        !expr.table_options.contains_key(METRIC_TABLE_PARTITIONS_KEY),
        InvalidSqlSnafu {
            err_msg: PHYSICAL_TABLE_REQUIRED
        }
    );
    Ok(())
}

/// LIKE copies only visible columns, so explicit rules cannot reference hidden keys.
pub(crate) fn validate_create_like(table: &TableInfo, partitions: &Partitions) -> Result<()> {
    if table.meta.engine == METRIC_ENGINE_NAME && table.is_physical_table() {
        ensure!(
            !partitions
                .column_list
                .iter()
                .any(|column| is_metric_engine_internal_column(&column.value)),
            NotSupportedSnafu {
                feat: "CREATE TABLE LIKE for physical metric tables with custom partitions on internal columns"
            }
        );
    }
    Ok(())
}

/// Rejects repartition targets that divide a physical metric table by `__tsid`.
/// A single target only merges partitions, so tables already split by `__tsid`
/// can still be merged back.
#[cfg(any(test, not(feature = "enterprise")))]
pub(crate) fn reject_tsid_split(
    table: &TableInfo,
    explicit_columns: Option<&[String]>,
    targets: &[PartitionExpr],
) -> Result<()> {
    if table.meta.engine != METRIC_ENGINE_NAME || !table.is_physical_table() {
        return Ok(());
    }
    let mut columns = std::collections::HashSet::new();
    if targets.len() > 1 {
        for target in targets {
            target.collect_column_names(&mut columns);
        }
    }
    columns.extend(explicit_columns.unwrap_or_default().iter().cloned());
    ensure!(
        !columns.contains(DATA_SCHEMA_TSID_COLUMN_NAME),
        NotSupportedSnafu {
            feat: "partitioning a physical metric table by __tsid requires GreptimeDB Enterprise; use __table_id instead"
        }
    );
    Ok(())
}

/// Consumes the CREATE-only option. The region request retains the user schema.
/// Without any partition setting, a physical metric table gets the default count.
pub(crate) fn expand(
    create: &mut CreateTableExpr,
    partitions: Option<&Partitions>,
) -> Result<Option<MetricPartitions>> {
    let Some(value) = create.table_options.remove(METRIC_TABLE_PARTITIONS_KEY) else {
        // The column hint is only valid on an unpartitioned table.
        let use_default = is_physical_metric(create)
            && partitions.is_none()
            && !create
                .table_options
                .contains_key(REPARTITION_COLUMN_HINT_KEY);
        return if use_default {
            metric_partitions(DEFAULT_METRIC_TABLE_PARTITIONS)
        } else {
            Ok(None)
        };
    };
    ensure!(
        is_physical_metric(create),
        InvalidSqlSnafu {
            err_msg: PHYSICAL_TABLE_REQUIRED
        }
    );
    ensure!(
        partitions.is_none(),
        InvalidSqlSnafu {
            err_msg: "metric_table_partitions cannot be combined with PARTITION ON COLUMNS"
        }
    );
    let count = value.parse::<u32>().map_err(|_| {
        InvalidSqlSnafu {
            err_msg: format!("Invalid metric_table_partitions: {value}"),
        }
        .build()
    })?;
    metric_partitions(count)
}

/// One partition leaves the table unpartitioned, so it can choose its keys later.
fn metric_partitions(count: u32) -> Result<Option<MetricPartitions>> {
    if count == 1 {
        return Ok(None);
    }
    let exprs = hash_partitions(count)?;
    let keys = METRIC_PARTITION_COLUMNS.map(String::from).to_vec();
    MultiDimPartitionRule::try_new(keys.clone(), vec![], exprs.clone(), true)
        .context(InvalidPartitionSnafu)?;
    Ok(Some(MetricPartitions {
        expressions: exprs,
        keys,
    }))
}

/// Only the catalog needs the identity keys here. The engine generates their
/// IDs and indexes when it creates the physical data region.
pub(crate) fn catalog_columns(
    create: &CreateTableExpr,
    keys: &[String],
) -> Option<[ColumnSchema; 2]> {
    (is_physical_metric(create) && keys == METRIC_PARTITION_COLUMNS).then(|| {
        [
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME,
                ConcreteDataType::uint64_datatype(),
                false,
            ),
        ]
    })
}

/// Reconstructs the shorthand only while the live rules still match the original
/// equal-width split. Region order may change independently of the expressions.
/// An unpartitioned table is rendered as one partition, so replaying the statement
/// does not apply the default count.
pub(crate) fn restore_shorthand(
    table: &mut TableInfoRef,
    partitions: &[PartitionInfoWithVersion],
) -> bool {
    let count = if table.has_metric_partition_keys() {
        matching_count(partitions)
    } else {
        is_unpartitioned_physical_metric(table).then_some(1)
    };
    let Some(count) = count else {
        return false;
    };
    Arc::make_mut(table)
        .meta
        .options
        .extra_options
        .insert(METRIC_TABLE_PARTITIONS_KEY.to_string(), count.to_string());
    true
}

fn is_physical_metric(create: &CreateTableExpr) -> bool {
    create.engine == METRIC_ENGINE_NAME
        && create
            .table_options
            .contains_key(PHYSICAL_TABLE_METADATA_KEY)
}

/// A column hint already keeps a replayed CREATE unpartitioned.
fn is_unpartitioned_physical_metric(table: &TableInfo) -> bool {
    table.meta.engine == METRIC_ENGINE_NAME
        && table.is_physical_table()
        && table.meta.partition_key_indices.is_empty()
        && !table
            .meta
            .options
            .extra_options
            .contains_key(REPARTITION_COLUMN_HINT_KEY)
}

fn hash_partitions(count: u32) -> Result<Vec<PartitionExpr>> {
    let bounds = iceberg_hash_bounds(METRIC_TABLE_PARTITIONS_KEY, count.into()).map_err(|_| {
        InvalidSqlSnafu {
            err_msg: format!(
                "metric_table_partitions must be between 1 and \
                         {ICEBERG_HASH_MAX_BUCKETS}, got {count}"
            ),
        }
        .build()
    })?;
    let hash = || Operand::IcebergHash(IcebergHash::new(DATA_SCHEMA_TABLE_ID_COLUMN_NAME));
    let mut exprs = Vec::with_capacity(count as usize);
    let mut lower: Option<PartitionExpr> = None;
    for bound in bounds {
        let upper = hash().lt(Value::Int32(bound));
        exprs.push(match lower {
            Some(left) => left.and(upper),
            None => upper,
        });
        lower = Some(hash().gt_eq(Value::Int32(bound)));
    }
    exprs.extend(lower);
    Ok(exprs)
}

fn matching_count(partitions: &[PartitionInfoWithVersion]) -> Option<u32> {
    let count = partitions.len().try_into().ok()?;
    let mut expected = hash_partitions(count).ok()?;
    let mut actual = partitions
        .iter()
        .map(|p| p.partition_expr.as_deref())
        .collect::<Option<Vec<_>>>()?;
    expected.sort_unstable();
    actual.sort_unstable();
    expected.iter().eq(actual).then_some(count)
}

#[cfg(test)]
mod tests {
    use partition::expr::col;
    use session::context::QueryContext;
    use store_api::storage::RegionId;

    use super::*;
    use crate::statement::ddl::tests::create_expr_from_sql;
    use crate::statement::partition::{create_partitions_stmt, prepare_table_partitions};

    #[test]
    fn test_metric_table_partitions_match_live_rules() {
        let mut routes = hash_partitions(3)
            .unwrap()
            .into_iter()
            .rev()
            .enumerate()
            .map(|(i, expr)| PartitionInfoWithVersion {
                id: RegionId::new(42, i as u32),
                partition_expr: Some(Arc::new(expr)),
                partition_expr_version: None,
            })
            .collect::<Vec<_>>();
        assert_eq!(matching_count(&routes), Some(3));

        // A different boundary with the same number of regions must not be
        // rendered as the original equal-width split.
        let hash = Operand::IcebergHash(IcebergHash::new(DATA_SCHEMA_TABLE_ID_COLUMN_NAME));
        routes[0].partition_expr = Some(Arc::new(hash.gt_eq(Value::Int32(123))));
        assert_eq!(matching_count(&routes), None);
        routes[0].partition_expr = None;
        assert_eq!(matching_count(&routes), None);
    }

    fn physical_table(options: &str) -> (Vec<PartitionExpr>, TableInfoRef) {
        let mut create = create_expr_from_sql(&format!(
            "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY)
             ENGINE=metric WITH (physical_metric_table=''{options})"
        ));
        let (exprs, info) =
            prepare_table_partitions(&mut create, None, &QueryContext::arc()).unwrap();
        (exprs, Arc::new(info))
    }

    #[test]
    fn test_default_partitions() {
        for (options, expected) in [
            ("", 16),
            (", sst_format='narthex'", 16),
            (", metric_table_partitions='1'", 0),
            (", metric_table_partitions='4'", 4),
            (", 'repartition.column.hint'='host'", 0),
        ] {
            let (exprs, table) = physical_table(options);
            assert_eq!(exprs.len(), expected, "{options}");
            assert_eq!(table.has_metric_partition_keys(), expected > 0, "{options}");
        }

        let ctx = QueryContext::arc();
        for sql in [
            "CREATE TABLE t (ts TIMESTAMP TIME INDEX, val DOUBLE)",
            "CREATE TABLE t (ts TIMESTAMP TIME INDEX, val DOUBLE)
             ENGINE=metric WITH (on_physical_table='phy')",
        ] {
            let mut create = create_expr_from_sql(sql);
            let (exprs, _) = prepare_table_partitions(&mut create, None, &ctx).unwrap();
            assert!(exprs.is_empty(), "{sql}");
        }
        let explicit = Partitions {
            column_list: vec!["host".into()],
            exprs: vec![],
        };
        let mut create = create_expr_from_sql(
            "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY)
             ENGINE=metric WITH (physical_metric_table='')",
        );
        let (exprs, _) = prepare_table_partitions(&mut create, Some(explicit), &ctx).unwrap();
        assert!(exprs.is_empty());
    }

    #[test]
    fn test_partition_count_range() {
        for count in ["0", "1025"] {
            let mut create = create_expr_from_sql(&format!(
                "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE)
                 ENGINE=metric WITH (physical_metric_table='', metric_table_partitions='{count}')"
            ));
            let err = expand(&mut create, None).err().unwrap().to_string();
            assert!(err.contains("between 1 and 1024"), "{err}");
        }
    }

    #[test]
    fn test_unpartitioned_table_replays_as_one_partition() {
        for (options, expected) in [
            (", metric_table_partitions='1'", Some("1")),
            (", 'repartition.column.hint'='host'", None),
        ] {
            let (_, mut table) = physical_table(options);
            let region = PartitionInfoWithVersion {
                id: RegionId::new(42, 0),
                partition_expr: None,
                partition_expr_version: None,
            };
            create_partitions_stmt(&mut table, &[region]).unwrap();
            assert_eq!(
                table
                    .meta
                    .options
                    .extra_options
                    .get(METRIC_TABLE_PARTITIONS_KEY)
                    .map(String::as_str),
                expected
            );
        }
    }

    #[test]
    fn test_reject_tsid_split() {
        let (_, table) = physical_table("");
        let id = || col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let tsid = || col(DATA_SCHEMA_TSID_COLUMN_NAME);
        let by_id = [id().lt(Value::UInt32(10)), id().gt_eq(Value::UInt32(10))];
        let by_tsid = [
            tsid().lt(Value::UInt64(10)),
            tsid().gt_eq(Value::UInt64(10)),
        ];
        let keys = METRIC_PARTITION_COLUMNS.map(String::from);

        reject_tsid_split(&table, None, &by_id).unwrap();
        reject_tsid_split(&table, Some(&keys[..1]), &by_id).unwrap();
        // Merging partitions that an Enterprise cluster split by __tsid.
        reject_tsid_split(&table, None, &by_tsid[..1]).unwrap();

        // The catalog keys already include __tsid, so a split can omit ON COLUMNS.
        let err = reject_tsid_split(&table, None, &by_tsid).unwrap_err();
        assert!(err.to_string().contains("Enterprise"), "{err}");
        assert!(reject_tsid_split(&table, Some(&keys), &by_id).is_err());
    }
}
