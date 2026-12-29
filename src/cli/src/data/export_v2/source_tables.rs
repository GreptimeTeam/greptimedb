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

//! The tables that a run of an incremental snapshot exports, and their DDL.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use snafu::{ResultExt, ensure};
use sql::ast::ObjectName;
use sql::statements::statement::Statement;

use crate::data::export_v2::command::build_schema_ddl;
use crate::data::export_v2::data::table_file_name;
use crate::data::export_v2::error::{ParseDdlSnafu, Result, SchemaNotFoundSnafu};
use crate::data::export_v2::extractor::SchemaExtractor;
use crate::data::export_v2::incremental::{DroppedColumns, TablesBySchema};
use crate::data::export_v2::manifest::DataFormat;
use crate::data::export_v2::schema::SchemaSnapshot;
use crate::data::import_v2::command::iter_ddl_statements;
use crate::data::import_v2::executor::parse_ddl;
use crate::data::import_v2::preflight::table_name;
use crate::data::path::{ddl_path_in, schema_dir_for_run};
use crate::data::schema_diff::{Difference, TableDefinition};
use crate::data::snapshot_storage::SnapshotStorage;
use crate::database::DatabaseClient;

/// Number of names that a message lists before it only counts them.
const MAX_LISTED_NAMES: usize = 10;

/// The schemas of a snapshot as the source defines them now.
pub(crate) struct SourceSchemas {
    index: SchemaSnapshot,
    /// Definitions of the tables in the schemas.
    pub(crate) tables: SourceTables,
}

impl SourceSchemas {
    /// Reads the definitions of the given schemas from the source.
    pub(crate) async fn read(client: &DatabaseClient, schemas: &[String]) -> Result<Self> {
        let catalog = client.catalog();
        let index = SchemaExtractor::new(client, catalog)
            .extract(Some(schemas))
            .await?;
        let mut tables = SourceTables::default();
        for (schema, found) in schemas.iter().zip(&index.schemas) {
            // The extractor also accepts a name that differs by case.
            ensure!(
                *schema == found.name,
                SchemaNotFoundSnafu {
                    catalog,
                    schema,
                    candidates: vec![found.name.clone()],
                }
            );
            let ddl = build_schema_ddl(client, catalog, schema).await?;
            tables.parse(catalog, schema, &ddl)?;
        }
        Ok(Self { index, tables })
    }

    /// Writes the schema files of the run with the given schema id. `tables` can
    /// define more tables than the source has.
    pub(crate) async fn write(
        &self,
        storage: &dyn SnapshotStorage,
        schema_id: u32,
        tables: &SourceTables,
    ) -> Result<()> {
        let schema_dir = schema_dir_for_run(schema_id);
        storage.write_schema(&schema_dir, &self.index).await?;
        for (schema, ddl) in &tables.schemas {
            storage
                .write_text(&ddl_path_in(&schema_dir, schema), &ddl.render(schema))
                .await?;
        }
        Ok(())
    }
}

/// The definitions in the DDL of the source or of a run, by schema.
#[derive(Clone, Default)]
pub(crate) struct SourceTables {
    schemas: BTreeMap<String, SchemaDdl>,
}

#[derive(Clone, Default)]
struct SchemaDdl {
    /// The statements that create neither a table nor a view.
    database: Vec<String>,
    tables: BTreeMap<String, Table>,
    views: BTreeMap<String, String>,
}

#[derive(Clone)]
struct Table {
    sql: String,
    definition: TableDefinition,
}

/// The DDL that a run publishes, after comparing older DDL with the source.
pub(crate) struct MergedTables {
    pub(crate) tables: SourceTables,
    pub(crate) dropped_columns: DroppedColumns,
    /// Tables whose data was exported under a definition that does not fit
    /// `tables`.
    pub(crate) outdated: TablesBySchema,
}

impl SourceTables {
    /// Reads the definitions that the run with the given schema id wrote.
    pub(crate) async fn load(
        storage: &dyn SnapshotStorage,
        catalog: &str,
        schemas: &[String],
        schema_id: u32,
    ) -> Result<Self> {
        let schema_dir = schema_dir_for_run(schema_id);
        let mut tables = Self::default();
        for schema in schemas {
            let ddl = storage.read_text(&ddl_path_in(&schema_dir, schema)).await?;
            tables.parse(catalog, schema, &ddl)?;
        }
        Ok(tables)
    }

    fn parse(&mut self, catalog: &str, schema: &str, content: &str) -> Result<()> {
        let ddl = self.schemas.entry(schema.to_string()).or_default();
        for sql in iter_ddl_statements(content) {
            for statement in parse_ddl(&sql).context(ParseDdlSnafu { schema })? {
                let name = |name: &ObjectName| {
                    table_name(name, catalog, schema)
                        .map(ToString::to_string)
                        .context(ParseDdlSnafu { schema })
                };
                if let Statement::CreateView(view) = &statement {
                    ddl.views.insert(name(&view.name)?, sql.clone());
                } else if let Some(definition) = TableDefinition::from_statement(statement) {
                    let sql = sql.clone();
                    ddl.tables
                        .insert(name(definition.name())?, Table { sql, definition });
                } else {
                    ddl.database.push(sql.clone());
                }
            }
        }
        Ok(())
    }

    /// Merges this DDL of an earlier run into the `current` definitions of the
    /// source. Tables that the source dropped keep their definition, because the
    /// snapshot keeps their data.
    ///
    /// `dropped_columns` holds the columns that the exported data can have
    /// although this DDL lacks them.
    pub(crate) fn merge(&self, dropped_columns: &DroppedColumns, current: &Self) -> MergedTables {
        let mut merged = MergedTables {
            tables: current.clone(),
            dropped_columns: dropped_columns.clone(),
            outdated: TablesBySchema::new(),
        };
        for (schema, before) in &self.schemas {
            let ddl = merged.tables.schemas.entry(schema.clone()).or_default();
            let dropped = merged.dropped_columns.entry(schema.clone()).or_default();
            // A logical table can only be kept if its physical table is there.
            let (physical, others): (Vec<_>, Vec<_>) = before
                .tables
                .iter()
                .partition(|(_, table)| table.definition.is_metric_physical());
            for (name, table) in physical.into_iter().chain(others) {
                let fits = if let Some(now) = ddl.tables.get(name) {
                    let columns = dropped.entry(name.clone()).or_default();
                    still_fits(&table.definition, &now.definition, columns)
                } else if ddl.can_add(name, &table.definition) {
                    ddl.tables.insert(name.clone(), table.clone());
                    true
                } else {
                    false
                };
                if !fits {
                    // All data of the table is replaced, so no old column is left.
                    dropped.remove(name);
                    merged
                        .outdated
                        .entry(schema.clone())
                        .or_default()
                        .insert(name.clone());
                }
            }
            dropped.retain(|_, columns| !columns.is_empty());
        }
        merged
            .dropped_columns
            .retain(|_, tables| !tables.is_empty());
        merged
    }

    /// Returns the tables of a schema that have data files. The data of a Metric
    /// physical table is in the files of its logical tables.
    pub(crate) fn exported(&self, schema: &str) -> BTreeSet<&str> {
        self.definitions(schema)
            .filter(|(_, table)| !table.is_metric_physical())
            .map(|(name, _)| name)
            .collect()
    }

    /// Returns the tables with data files that a plan names for a schema. A Metric
    /// physical table stands for its logical tables.
    pub(crate) fn planned(&self, schema: &str, plan: &TablesBySchema) -> BTreeSet<&str> {
        let Some(plan) = plan.get(schema) else {
            return BTreeSet::new();
        };
        self.definitions(schema)
            .filter(|(name, table)| {
                !table.is_metric_physical()
                    && (plan.contains(*name)
                        || table
                            .physical_table()
                            .is_some_and(|physical| plan.contains(physical)))
            })
            .map(|(name, _)| name)
            .collect()
    }

    fn definitions(&self, schema: &str) -> impl Iterator<Item = (&str, &TableDefinition)> {
        self.schemas
            .get(schema)
            .into_iter()
            .flat_map(|ddl| &ddl.tables)
            .map(|(name, table)| (name.as_str(), &table.definition))
    }
}

impl SchemaDdl {
    /// Returns whether a table that the source dropped can be created beside the
    /// tables and views of this DDL.
    fn can_add(&self, name: &str, table: &TableDefinition) -> bool {
        !self.views.contains_key(name)
            && table.physical_table().is_none_or(|physical| {
                self.tables
                    .get(physical)
                    .is_some_and(|physical| physical.definition.can_hold(table))
            })
    }

    /// Returns the DDL in the order in which import can execute it.
    fn render(&self, schema: &str) -> String {
        let (physical, others): (Vec<_>, Vec<_>) = self
            .tables
            .values()
            .partition(|table| table.definition.is_metric_physical());
        let statements = self
            .database
            .iter()
            .chain(physical.into_iter().chain(others).map(|table| &table.sql))
            .chain(self.views.values());
        let mut ddl = format!("-- Schema: {schema}\n");
        for sql in statements {
            ddl.push_str(sql);
            ddl.push_str(";\n");
        }
        ddl
    }
}

/// Returns whether data that was exported under the definition `before` can be
/// imported under the definition `now`, and records the columns that it can have
/// and `now` lacks in `dropped_columns`.
fn still_fits(
    before: &TableDefinition,
    now: &TableDefinition,
    dropped_columns: &mut BTreeSet<String>,
) -> bool {
    let mut fits = true;
    for difference in before.compare(now) {
        match difference {
            // Import ignores a file column that the table lacks.
            Difference::SnapshotOnly(column) => {
                dropped_columns.insert(column.to_string());
            }
            // Import matches columns by name, so the key does not matter.
            Difference::PrimaryKey(..) => {}
            _ => fits = false,
        }
    }
    // Old data would fill a new column that reuses the name of a dropped one.
    fits && !now
        .column_names()
        .any(|column| dropped_columns.contains(column))
}

/// Returns the names of the data files of the given tables.
pub(crate) fn file_names<'a>(
    tables: impl IntoIterator<Item = &'a str>,
    snapshot_uri: &str,
    format: DataFormat,
) -> Result<HashMap<String, &'a str>> {
    tables
        .into_iter()
        .map(|table| Ok((table_file_name(snapshot_uri, table, format)?, table)))
        .collect()
}

/// Joins the first names and counts the others.
pub(crate) fn list_names<'a>(names: impl IntoIterator<Item = &'a String>) -> String {
    let names: Vec<_> = names.into_iter().map(String::as_str).collect();
    let listed = names[..names.len().min(MAX_LISTED_NAMES)].join(", ");
    match names.len().saturating_sub(MAX_LISTED_NAMES) {
        0 => listed,
        more => format!("{listed} and {more} more"),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn tables(ddl: &str) -> SourceTables {
        let mut tables = SourceTables::default();
        tables.parse("greptime", "public", ddl).unwrap();
        tables
    }

    fn by_schema(names: &[&str]) -> TablesBySchema {
        let names = names.iter().map(ToString::to_string).collect();
        TablesBySchema::from([("public".to_string(), names)])
    }

    const DDL: &str = r#"-- Schema: public
        CREATE DATABASE IF NOT EXISTS "public";
        CREATE TABLE IF NOT EXISTS "phy" (ts TIMESTAMP TIME INDEX, val DOUBLE)
            ENGINE=metric WITH (physical_metric_table = 'true');
        CREATE TABLE IF NOT EXISTS "requests" (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE)
            ENGINE=metric WITH (on_physical_table = 'phy');
        CREATE TABLE IF NOT EXISTS "errors" (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE)
            ENGINE=metric WITH (on_physical_table = 'phy');
        CREATE TABLE IF NOT EXISTS "cpu" (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE);
        CREATE VIEW IF NOT EXISTS "recent" AS SELECT * FROM cpu;"#;

    #[test]
    fn plans_name_the_tables_with_data_files() {
        let tables = tables(DDL);
        assert_eq!(
            tables.exported("public"),
            BTreeSet::from(["cpu", "errors", "requests"])
        );
        let planned = |names: &[&str]| {
            tables
                .planned("public", &by_schema(names))
                .into_iter()
                .collect::<Vec<_>>()
        };
        assert_eq!(planned(&["cpu"]), ["cpu"]);
        assert_eq!(planned(&["phy"]), ["errors", "requests"]);
        assert_eq!(planned(&["errors"]), ["errors"]);
        assert_eq!(planned(&["dropped"]), [""; 0]);
        assert!(tables.planned("other", &TablesBySchema::new()).is_empty());
    }

    /// Merges `DDL` into a version of it in which `from` is replaced by `to`.
    fn merge(from: &str, to: &str, dropped_columns: &DroppedColumns) -> MergedTables {
        assert!(DDL.contains(from), "{from}");
        tables(DDL).merge(dropped_columns, &tables(&DDL.replace(from, to)))
    }

    fn cpu_columns(names: &[&str]) -> DroppedColumns {
        let names = names.iter().map(ToString::to_string).collect();
        let tables = BTreeMap::from([("cpu".to_string(), names)]);
        DroppedColumns::from([("public".to_string(), tables)])
    }

    #[test]
    fn only_changes_that_do_not_fit_the_data_make_it_outdated() {
        const CPU: &str = r#""cpu" (host STRING PRIMARY KEY, ts"#;
        let none = DroppedColumns::new();
        let old = cpu_columns(&["old"]);
        for (now, before, after) in [
            (CPU, &none, &none),
            (CPU, &old, &old),
            (
                r#""cpu" (host STRING, dc STRING, n INT NOT NULL DEFAULT 0, PRIMARY KEY (host, dc), ts"#,
                &old,
                &old,
            ),
            (r#""cpu" (ts"#, &none, &cpu_columns(&["host"])),
            (
                r#""cpu" (dc STRING, ts"#,
                &old,
                &cpu_columns(&["host", "old"]),
            ),
        ] {
            let merged = merge(CPU, now, before);
            assert_eq!(merged.outdated, TablesBySchema::new(), "{now}");
            assert_eq!(merged.dropped_columns, *after, "{now}");
        }
        for now in [
            r#""cpu" (host INT PRIMARY KEY, ts"#,
            r#""cpu" (host STRING PRIMARY KEY, dc STRING NOT NULL, ts"#,
            r#""cpu" (host STRING PRIMARY KEY, ts2"#,
            r#""cpu" (host STRING PRIMARY KEY, "old" STRING, ts"#,
        ] {
            let merged = merge(CPU, now, &old);
            assert_eq!(merged.outdated, by_schema(&["cpu"]), "{now}");
            assert_eq!(merged.dropped_columns, none, "{now}");
        }
    }

    #[test]
    fn dropped_tables_keep_their_definition() {
        let ddl = |content: &str| {
            let tables = tables(content);
            tables.schemas["public"].render("public")
        };
        let source = r#"CREATE DATABASE IF NOT EXISTS "public";
            CREATE TABLE "new" (ts TIMESTAMP TIME INDEX);
            CREATE VIEW "latest" AS SELECT * FROM "new";"#;
        let merged = tables(DDL).merge(&DroppedColumns::new(), &tables(source));
        assert_eq!(merged.outdated, TablesBySchema::new());
        assert_eq!(
            merged.tables.exported("public"),
            BTreeSet::from(["cpu", "errors", "new", "requests"])
        );
        // The physical table comes before its logical tables, and views come last.
        let rendered = merged.tables.schemas["public"].render("public");
        assert_eq!(ddl(&rendered), rendered);
        let names: Vec<_> = rendered
            .lines()
            .filter(|line| line.starts_with("CREATE"))
            .map(|line| line.split('"').nth(1).unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "public", "phy", "cpu", "errors", "new", "requests", "latest"
            ]
        );

        // Views are not kept.
        let merged = merged.tables.merge(&DroppedColumns::new(), &tables(DDL));
        assert_eq!(merged.outdated, TablesBySchema::new());
        assert!(merged.tables.exported("public").contains("new"));
        assert!(!merged.tables.schemas["public"].views.contains_key("latest"));
    }

    #[test]
    fn dropped_tables_that_cannot_be_created_are_left_out() {
        let source = |ddl: &str| tables(DDL).merge(&cpu_columns(&["old"]), &tables(ddl));

        let merged = source(r#"CREATE VIEW "cpu" AS SELECT 1;"#);
        assert_eq!(merged.outdated, by_schema(&["cpu"]));
        assert_eq!(merged.dropped_columns, DroppedColumns::new());
        assert_eq!(
            merged.tables.exported("public"),
            BTreeSet::from(["errors", "requests"])
        );

        // Logical tables need the physical table that their data was written to.
        for ddl in [
            r#"CREATE VIEW "phy" AS SELECT 1;"#,
            r#"CREATE TABLE "phy" (ts TIMESTAMP TIME INDEX);"#,
            r#"CREATE TABLE "phy" (ts2 TIMESTAMP TIME INDEX, val DOUBLE)
                ENGINE=metric WITH (physical_metric_table = 'true');"#,
        ] {
            let mut merged = source(ddl);
            merged.outdated.get_mut("public").unwrap().remove("phy");
            assert_eq!(merged.outdated, by_schema(&["errors", "requests"]), "{ddl}");
            let tables = merged.tables.exported("public");
            assert!(tables.contains("cpu"), "{ddl}");
            assert!(!tables.contains("errors"), "{ddl}");
        }

        // A table that became a physical table has no data files of its own.
        let merged = source(
            r#"CREATE TABLE "cpu" (ts TIMESTAMP TIME INDEX, val DOUBLE)
                ENGINE=metric WITH (physical_metric_table = 'true');"#,
        );
        assert_eq!(merged.outdated, by_schema(&["cpu"]));
        assert!(!merged.tables.exported("public").contains("cpu"));
    }

    #[test]
    fn long_name_lists_are_cut() {
        let names: Vec<_> = (0..12).map(|i| i.to_string()).collect();
        assert_eq!(list_names(&names[..2]), "0, 1");
        assert_eq!(
            list_names(&names),
            "0, 1, 2, 3, 4, 5, 6, 7, 8, 9 and 2 more"
        );
    }
}
