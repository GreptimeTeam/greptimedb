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

use sql::ast::{ColumnOption, DataType};
use sql::statements::create::{Column, CreateExternalTable, CreateTable, TableConstraint};
use sql::statements::{has_primary_key_option, sql_data_type_to_concrete_data_type};
use store_api::metric_engine_consts::{
    LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY,
};

/// Table roles have distinct schema comparison rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableRole {
    Ordinary,
    MetricPhysical,
    MetricLogical,
    External,
}

impl fmt::Display for TableRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ordinary => "ordinary",
            Self::MetricPhysical => "Metric physical",
            Self::MetricLogical => "Metric logical",
            Self::External => "external",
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
    Engine(String, String),
    Role(TableRole, TableRole),
}

impl fmt::Display for Difference<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SnapshotOnly(name) => write!(
                f,
                "column {name:?} is missing on the target. Import will not add the column; any values for it in the snapshot will not be imported."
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

/// Compares parsed definitions without classifying the severity of a change.
pub(crate) fn compare<'a>(
    snapshot: &'a CreateTable,
    target: &'a CreateTable,
) -> Vec<Difference<'a>> {
    compare_definitions(
        TableDefinition::Table(snapshot),
        TableDefinition::Table(target),
    )
}

/// A parsed table definition used for schema comparison.
#[derive(Clone, Copy)]
pub(crate) enum TableDefinition<'a> {
    Table(&'a CreateTable),
    External(&'a CreateExternalTable),
}

/// Compares parsed definitions, including internal and external table kinds.
pub(crate) fn compare_definitions<'a>(
    snapshot: TableDefinition<'a>,
    target: TableDefinition<'a>,
) -> Vec<Difference<'a>> {
    let mut diffs = Vec::new();
    let from_engine = engine_label(snapshot);
    let to_engine = engine_label(target);
    if !from_engine.eq_ignore_ascii_case(&to_engine) {
        diffs.push(Difference::Engine(from_engine, to_engine));
    }
    let from = role(snapshot);
    let to = role(target);
    // Physical tables accumulate columns as logical tables are created.
    let physical = from == TableRole::MetricPhysical || to == TableRole::MetricPhysical;
    if from != to {
        diffs.push(Difference::Role(from, to));
    }
    if physical {
        return diffs;
    }

    let from_key = primary_key(snapshot.columns(), snapshot.constraints());
    let to_key = primary_key(target.columns(), target.constraints());
    let logical_metric_tables = from == TableRole::MetricLogical && to == TableRole::MetricLogical;
    let same_key = if logical_metric_tables {
        from_key.iter().copied().collect::<HashSet<_>>()
            == to_key.iter().copied().collect::<HashSet<_>>()
    } else {
        from_key == to_key
    };
    if !same_key {
        diffs.push(Difference::PrimaryKey(from_key, to_key));
    }
    let from_time = time_index(snapshot.constraints());
    let to_time = time_index(target.constraints());
    if from_time != to_time {
        diffs.push(Difference::TimeIndex(from_time, to_time));
    }

    let mut remaining: HashMap<_, _> = target
        .columns()
        .iter()
        .map(|c| (c.name().value.as_str(), c))
        .collect();
    for column in snapshot.columns() {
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
    for column in target.columns() {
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

impl<'a> TableDefinition<'a> {
    fn engine(self) -> &'a str {
        match self {
            Self::Table(table) => table.engine.as_str(),
            Self::External(table) => table.engine.as_str(),
        }
    }

    fn columns(self) -> &'a [Column] {
        match self {
            Self::Table(table) => &table.columns,
            Self::External(table) => &table.columns,
        }
    }

    fn constraints(self) -> &'a [TableConstraint] {
        match self {
            Self::Table(table) => &table.constraints,
            Self::External(table) => &table.constraints,
        }
    }
}

fn engine_label(table: TableDefinition<'_>) -> String {
    match table {
        TableDefinition::Table(_) => table.engine().to_string(),
        TableDefinition::External(_) => format!("external ({})", table.engine()),
    }
}

fn role(table: TableDefinition<'_>) -> TableRole {
    let TableDefinition::Table(table) = table else {
        return TableRole::External;
    };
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

fn primary_key<'a>(
    columns: &'a [Column],
    constraints: &'a [TableConstraint],
) -> Vec<&'a str> {
    for constraint in constraints {
        if let TableConstraint::PrimaryKey { columns } = constraint {
            return columns.iter().map(|c| c.value.as_str()).collect();
        }
    }
    columns
        .iter()
        .filter(|c| has_primary_key_option(&c.column_def))
        .map(|c| c.name().value.as_str())
        .collect()
}

fn time_index(constraints: &[TableConstraint]) -> &str {
    constraints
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
    fn metric_logical_primary_keys_ignore_order_but_not_membership() {
        let snapshot = table(
            "(ts TIMESTAMP TIME INDEX, a STRING, b STRING, c STRING, \
             PRIMARY KEY (a, b)) ENGINE=metric WITH(on_physical_table='p')",
        );
        let reordered = table(
            "(ts TIMESTAMP TIME INDEX, a STRING, b STRING, c STRING, \
             PRIMARY KEY (b, a)) ENGINE=metric WITH(on_physical_table='p')",
        );
        let different = table(
            "(ts TIMESTAMP TIME INDEX, a STRING, b STRING, c STRING, \
             PRIMARY KEY (a, c)) ENGINE=metric WITH(on_physical_table='p')",
        );

        assert!(compare(&snapshot, &reordered).is_empty());
        assert_eq!(
            compare(&snapshot, &different),
            vec![Difference::PrimaryKey(vec!["a", "b"], vec!["a", "c"])]
        );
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
                Difference::Engine("metric".into(), "mito".into()),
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
