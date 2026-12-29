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

//! Structural differences between snapshot and target table definitions.

use std::collections::{HashMap, HashSet};
use std::fmt;

use datatypes::prelude::ConcreteDataType;
use sql::ast::{ColumnOption, DataType, ObjectName};
use sql::statements::create::{Column, CreateExternalTable, CreateTable, TableConstraint};
use sql::statements::statement::Statement;
use sql::statements::{has_primary_key_option, sql_data_type_to_concrete_data_type};
use store_api::metric_engine_consts::{
    LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY,
};

/// Table roles have distinct schema comparison rules.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TableRole {
    Ordinary,
    MetricPhysical,
    MetricLogical,
}

impl fmt::Display for TableRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ordinary => "ordinary",
            Self::MetricPhysical => "Metric physical",
            Self::MetricLogical => "Metric logical",
        })
    }
}

/// Paired values are in snapshot, target order.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Difference<'a> {
    SnapshotOnly(&'a str),
    RequiredOnTarget(&'a str),
    Type(&'a str, &'a DataType, &'a DataType),
    NullableToNotNull(&'a str),
    PrimaryKey(Vec<&'a str>, Vec<&'a str>),
    TimeIndex(&'a str, &'a str),
    Engine(&'a str, &'a str),
    Role(TableRole, TableRole),
}

impl fmt::Display for Difference<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SnapshotOnly(name) => write!(
                f,
                "column {name:?} is missing on the target. Import does not add the column and drops any data for it."
            ),
            Self::RequiredOnTarget(name) => write!(
                f,
                "target-only column {name:?} is NOT NULL without a default"
            ),
            Self::Type(name, from, to) => write!(f, "column {name:?} type: {from} -> {to}"),
            Self::NullableToNotNull(name) => write!(
                f,
                "column {name:?} is nullable in the snapshot but NOT NULL on the target"
            ),
            Self::PrimaryKey(from, to) => write!(f, "primary key: {from:?} -> {to:?}"),
            Self::TimeIndex(from, to) => write!(f, "time index: {from:?} -> {to:?}"),
            Self::Engine(from, to) => write!(f, "engine: {from} -> {to}"),
            Self::Role(from, to) => write!(f, "table role: {from} -> {to}"),
        }
    }
}

/// Table definitions returned by SHOW CREATE TABLE.
#[derive(Clone)]
pub(crate) enum TableDefinition {
    Table(CreateTable),
    External(CreateExternalTable),
}

impl TableDefinition {
    pub(crate) fn from_statement(statement: Statement) -> Option<Self> {
        match statement {
            Statement::CreateTable(table) => Some(Self::Table(table)),
            Statement::CreateExternalTable(table) => Some(Self::External(table)),
            _ => None,
        }
    }

    pub(crate) fn name(&self) -> &ObjectName {
        match self {
            Self::Table(table) => &table.name,
            Self::External(table) => &table.name,
        }
    }

    /// Returns whether the table is a Metric physical table, which holds the data
    /// of the logical tables on it and is not exported itself.
    pub(crate) fn is_metric_physical(&self) -> bool {
        matches!(self, Self::Table(table) if role(table) == TableRole::MetricPhysical)
    }

    /// Returns the physical table of a Metric logical table.
    pub(crate) fn physical_table(&self) -> Option<&str> {
        match self {
            Self::Table(table) if role(table) == TableRole::MetricLogical => {
                table.options.get(LOGICAL_TABLE_METADATA_KEY)
            }
            _ => None,
        }
    }

    /// Returns whether a Metric logical table can be created on this table. That
    /// adds missing labels and native histograms to a physical table, but not its
    /// time index or value column.
    pub(crate) fn can_hold(&self, logical: &Self) -> bool {
        let (Self::Table(physical), Self::Table(logical)) = (self, logical) else {
            return false;
        };
        role(physical) == TableRole::MetricPhysical
            && logical.columns.iter().all(|column| {
                let name = &column.name().value;
                match physical.columns.iter().find(|c| c.name().value == *name) {
                    Some(existing) => same_type(column.data_type(), existing.data_type()),
                    None => !matches!(
                        sql_data_type_to_concrete_data_type(column.data_type()),
                        Ok(ConcreteDataType::Timestamp(_) | ConcreteDataType::Float64(_))
                    ),
                }
            })
    }

    /// Returns the column names of a table, or nothing for an external table.
    pub(crate) fn column_names(&self) -> impl Iterator<Item = &str> {
        let columns = match self {
            Self::Table(table) => table.columns.as_slice(),
            Self::External(_) => &[],
        };
        columns.iter().map(|column| column.name().value.as_str())
    }

    /// External tables can infer their columns from the source. Only compare engines for them.
    pub(crate) fn compare<'a>(&'a self, target: &'a Self) -> Vec<Difference<'a>> {
        let (from, to) = match (self, target) {
            (Self::Table(a), Self::Table(b)) => return compare(a, b),
            (Self::Table(a), Self::External(b)) => (&a.engine, &b.engine),
            (Self::External(a), Self::Table(b)) => (&a.engine, &b.engine),
            (Self::External(a), Self::External(b)) => (&a.engine, &b.engine),
        };
        if from.eq_ignore_ascii_case(to) {
            Vec::new()
        } else {
            vec![Difference::Engine(from, to)]
        }
    }
}

fn compare<'a>(snapshot: &'a CreateTable, target: &'a CreateTable) -> Vec<Difference<'a>> {
    let mut diffs = Vec::new();
    if !snapshot.engine.eq_ignore_ascii_case(&target.engine) {
        diffs.push(Difference::Engine(&snapshot.engine, &target.engine));
    }
    let from = role(snapshot);
    let to = role(target);
    let logical = from == TableRole::MetricLogical && to == TableRole::MetricLogical;
    // Physical tables accumulate columns as logical tables are created.
    let physical = from == TableRole::MetricPhysical || to == TableRole::MetricPhysical;
    if from != to {
        diffs.push(Difference::Role(from, to));
    }
    if physical {
        return diffs;
    }

    let from_key = primary_key(snapshot);
    let to_key = primary_key(target);
    // Metric labels can arrive in different orders on different clusters.
    let same_key = from_key == to_key
        || (logical
            && from_key.iter().collect::<HashSet<_>>() == to_key.iter().collect::<HashSet<_>>());
    if !same_key {
        diffs.push(Difference::PrimaryKey(from_key, to_key));
    }
    let from_time = time_index(snapshot);
    let to_time = time_index(target);
    if from_time != to_time {
        diffs.push(Difference::TimeIndex(from_time, to_time));
    }

    let mut remaining: HashMap<_, _> = target
        .columns
        .iter()
        .map(|c| (c.name().value.as_str(), c))
        .collect();
    for column in &snapshot.columns {
        let name = column.name().value.as_str();
        let Some(other) = remaining.remove(name) else {
            diffs.push(Difference::SnapshotOnly(name));
            continue;
        };
        if !same_type(column.data_type(), other.data_type()) {
            diffs.push(Difference::Type(
                name,
                column.data_type(),
                other.data_type(),
            ));
        }
        if !not_null(column, from_time) && not_null(other, to_time) {
            diffs.push(Difference::NullableToNotNull(name));
        }
    }
    // Preserve DDL order even when several columns exist only on the target.
    for column in &target.columns {
        let name = column.name().value.as_str();
        if remaining.contains_key(name)
            && not_null(column, to_time)
            && !column
                .options()
                .iter()
                .any(|o| matches!(o.option, ColumnOption::Default(_)))
        {
            diffs.push(Difference::RequiredOnTarget(name));
        }
    }
    diffs
}

fn role(table: &CreateTable) -> TableRole {
    if table.engine.eq_ignore_ascii_case(METRIC_ENGINE_NAME) {
        if table.options.value(PHYSICAL_TABLE_METADATA_KEY).is_some() {
            return TableRole::MetricPhysical;
        }
        if table.options.value(LOGICAL_TABLE_METADATA_KEY).is_some() {
            return TableRole::MetricLogical;
        }
    }
    TableRole::Ordinary
}

fn primary_key(table: &CreateTable) -> Vec<&str> {
    for constraint in &table.constraints {
        if let TableConstraint::PrimaryKey { columns } = constraint {
            return columns.iter().map(|c| c.value.as_str()).collect();
        }
    }
    table
        .columns
        .iter()
        .filter(|c| has_primary_key_option(&c.column_def))
        .map(|c| c.name().value.as_str())
        .collect()
}

fn time_index(table: &CreateTable) -> &str {
    table
        .constraints
        .iter()
        .find_map(|constraint| match constraint {
            TableConstraint::TimeIndex { column } => Some(column.value.as_str()),
            _ => None,
        })
        .unwrap_or_default()
}

fn not_null(column: &Column, time_index: &str) -> bool {
    column.name().value == time_index
        || column
            .options()
            .iter()
            .any(|o| matches!(o.option, ColumnOption::NotNull))
}

fn same_type(left: &DataType, right: &DataType) -> bool {
    left == right
        || matches!(
            (sql_data_type_to_concrete_data_type(left), sql_data_type_to_concrete_data_type(right)),
            (Ok(a), Ok(b)) if a == b
        )
}

#[cfg(test)]
mod tests {
    use sql::statements::statement::Statement;

    use super::*;
    use crate::data::import_v2::executor::parse_ddl;

    fn table(definition: &str) -> CreateTable {
        let sql = format!("CREATE TABLE t {definition}");
        let Statement::CreateTable(table) = parse_ddl(&sql).unwrap().remove(0) else {
            panic!("expected CREATE TABLE");
        };
        table
    }

    #[test]
    fn reports_column_changes_in_import_direction() {
        let snapshot =
            table("(ts TIMESTAMP TIME INDEX, cpu DOUBLE, host STRING, zone_name STRING NOT NULL)");
        let target = table(
            "(ts TIMESTAMP TIME INDEX, host INT NOT NULL, zone_name STRING, \
             tag_name STRING NOT NULL, extra INT, n INT NOT NULL DEFAULT 0)",
        );
        assert_eq!(
            compare(&snapshot, &target),
            vec![
                Difference::SnapshotOnly("cpu"),
                Difference::Type(
                    "host",
                    snapshot.columns[2].data_type(),
                    target.columns[1].data_type()
                ),
                Difference::NullableToNotNull("host"),
                Difference::RequiredOnTarget("tag_name"),
            ]
        );
    }

    #[test]
    fn equivalent_definitions_have_no_differences() {
        let snapshot = table(r#"(ts TIMESTAMP TIME INDEX, "Host" STRING PRIMARY KEY, n INT)"#);
        let target = table(
            r#"(n INTEGER, "Host" STRING, ts TIMESTAMP(3), PRIMARY KEY ("Host"), TIME INDEX (ts))"#,
        );
        assert!(compare(&snapshot, &target).is_empty());
        assert!(compare(&target, &snapshot).is_empty());
    }

    #[test]
    fn compares_key_order_and_time_index() {
        let snapshot = table(
            "(ts TIMESTAMP TIME INDEX, ts2 TIMESTAMP NOT NULL, a STRING, b STRING, PRIMARY KEY (a, b))",
        );
        let target = table(
            "(ts TIMESTAMP NOT NULL, ts2 TIMESTAMP TIME INDEX, a STRING, b STRING, PRIMARY KEY (b, a))",
        );
        assert_eq!(
            compare(&snapshot, &target),
            vec![
                Difference::PrimaryKey(vec!["a", "b"], vec!["b", "a"]),
                Difference::TimeIndex("ts", "ts2"),
            ]
        );
    }

    #[test]
    fn metric_logical_keys_ignore_order_but_detect_changed_labels() {
        let logical = |key: &str| {
            table(&format!(
                "(ts TIMESTAMP TIME INDEX, a STRING, b STRING, c STRING, PRIMARY KEY ({key})) \
                 ENGINE=metric WITH(on_physical_table='p')"
            ))
        };
        let snapshot = logical("a, b");
        assert!(compare(&snapshot, &logical("b, a")).is_empty());
        assert_eq!(
            compare(&snapshot, &logical("a, c")),
            vec![Difference::PrimaryKey(vec!["a", "b"], vec!["a", "c"])]
        );
    }

    #[test]
    fn physical_table_takes_logical_tables_with_its_time_index_and_value() {
        let physical = TableDefinition::Table(table(
            "(ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING) ENGINE=metric WITH(physical_metric_table='')",
        ));
        let can_hold = |columns: &str| {
            physical.can_hold(&TableDefinition::Table(table(&format!(
                "({columns}) ENGINE=metric WITH(on_physical_table='t')"
            ))))
        };
        assert!(can_hold(
            "ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING, dc STRING, PRIMARY KEY (host, dc)"
        ));
        for columns in [
            "ts2 TIMESTAMP TIME INDEX, val DOUBLE",
            "ts TIMESTAMP(6) TIME INDEX, val DOUBLE",
            "ts TIMESTAMP TIME INDEX, val2 DOUBLE",
            "ts TIMESTAMP TIME INDEX, val STRING PRIMARY KEY",
        ] {
            assert!(!can_hold(columns), "{columns}");
        }

        let ordinary =
            TableDefinition::Table(table("(ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=mito"));
        assert!(!ordinary.can_hold(&ordinary));
    }

    #[test]
    fn only_engine_and_role_matter_for_metric_physical_tables() {
        let physical = table(
            "(ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY) ENGINE=metric WITH(physical_metric_table='')",
        );
        let expanded = table(
            "(ts TIMESTAMP TIME INDEX, host STRING, cpu DOUBLE) ENGINE=metric WITH(physical_metric_table='')",
        );
        let logical = table(
            "(ts TIMESTAMP TIME INDEX, cpu DOUBLE) ENGINE=metric WITH(on_physical_table='p')",
        );
        let ordinary = table("(other_ts TIMESTAMP TIME INDEX) ENGINE=mito");
        assert!(compare(&expanded, &physical).is_empty());
        assert_eq!(
            compare(&logical, &physical),
            vec![Difference::Role(
                TableRole::MetricLogical,
                TableRole::MetricPhysical
            )]
        );
        assert_eq!(
            compare(&physical, &ordinary),
            vec![
                Difference::Engine("metric", "mito"),
                Difference::Role(TableRole::MetricPhysical, TableRole::Ordinary),
            ]
        );
        let narrower = table("(ts TIMESTAMP TIME INDEX) ENGINE=metric WITH(on_physical_table='p')");
        assert_eq!(
            compare(&logical, &narrower),
            vec![Difference::SnapshotOnly("cpu")]
        );
    }
}
