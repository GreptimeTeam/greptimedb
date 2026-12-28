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

use std::collections::{BTreeMap, BTreeSet};

use snafu::{ResultExt, ensure};

use crate::data::export_v2::command::build_schema_ddl;
use crate::data::export_v2::error::{
    ParseDdlSnafu, Result, SchemaNotFoundSnafu, TableChangesUnsupportedSnafu,
};
use crate::data::export_v2::extractor::SchemaExtractor;
use crate::data::export_v2::incremental::TablesBySchema;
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
        let mut ddl = BTreeMap::new();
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
            ddl.insert(
                schema.clone(),
                build_schema_ddl(client, catalog, schema).await?,
            );
        }
        let tables = SourceTables::parse(catalog, ddl)?;
        Ok(Self { index, tables })
    }

    /// Writes the schema files of the run with the given schema id.
    pub(crate) async fn write(&self, storage: &dyn SnapshotStorage, schema_id: u32) -> Result<()> {
        let schema_dir = schema_dir_for_run(schema_id);
        storage.write_schema(&schema_dir, &self.index).await?;
        for (schema, ddl) in &self.tables.ddl {
            storage
                .write_text(&ddl_path_in(&schema_dir, schema), ddl)
                .await?;
        }
        Ok(())
    }
}

/// The table definitions in the DDL of a run.
pub(crate) struct SourceTables {
    /// DDL by schema.
    pub(crate) ddl: BTreeMap<String, String>,
    /// Definitions by schema and table name.
    tables: BTreeMap<String, BTreeMap<String, TableDefinition>>,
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
        let mut ddl = BTreeMap::new();
        for schema in schemas {
            let content = storage.read_text(&ddl_path_in(&schema_dir, schema)).await?;
            ddl.insert(schema.clone(), content);
        }
        Self::parse(catalog, ddl)
    }

    fn parse(catalog: &str, ddl: BTreeMap<String, String>) -> Result<Self> {
        let mut schemas = BTreeMap::new();
        for (schema, ddl) in &ddl {
            let mut tables = BTreeMap::new();
            for sql in iter_ddl_statements(ddl) {
                let statements = parse_ddl(&sql).context(ParseDdlSnafu { schema })?;
                for table in statements
                    .into_iter()
                    .filter_map(TableDefinition::from_statement)
                {
                    let name = table_name(table.name(), catalog, schema)
                        .context(ParseDdlSnafu { schema })?
                        .to_string();
                    tables.insert(name, table);
                }
            }
            schemas.insert(schema.clone(), tables);
        }
        Ok(Self {
            ddl,
            tables: schemas,
        })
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
            .filter(|(name, table)| match table.physical_table() {
                Some(physical) => plan.contains(physical),
                None => plan.contains(*name) && !table.is_metric_physical(),
            })
            .map(|(name, _)| name)
            .collect()
    }

    fn definitions(&self, schema: &str) -> impl Iterator<Item = (&str, &TableDefinition)> {
        self.tables
            .get(schema)
            .into_iter()
            .flatten()
            .map(|(name, table)| (name.as_str(), table))
    }

    /// Checks that the data exported under these definitions fits the current ones.
    ///
    /// New tables and new columns that import can fill are accepted.
    // TODO(jeremyhi): handle the other changes, see task 7 of #10725.
    pub(crate) fn check_changes(&self, current: &SourceTables) -> Result<()> {
        let mut changes = Vec::new();
        for (schema, tables) in &self.tables {
            let current = current.tables.get(schema);
            for (name, table) in tables {
                let Some(now) = current.and_then(|tables| tables.get(name)) else {
                    changes.push(format!("{schema}.{name} was dropped or renamed"));
                    continue;
                };
                // Import matches columns by name, so the key does not matter.
                if table
                    .compare(now)
                    .iter()
                    .any(|diff| !matches!(diff, Difference::PrimaryKey(..)))
                {
                    changes.push(format!("the definition of {schema}.{name} changed"));
                }
            }
        }
        ensure!(
            changes.is_empty(),
            TableChangesUnsupportedSnafu {
                changes: list_names(&changes),
            }
        );
        Ok(())
    }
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
        let ddl = BTreeMap::from([("public".to_string(), ddl.to_string())]);
        SourceTables::parse("greptime", ddl).unwrap()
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
            let names = names.iter().map(ToString::to_string).collect();
            let plan = TablesBySchema::from([("public".to_string(), names)]);
            tables
                .planned("public", &plan)
                .into_iter()
                .collect::<Vec<_>>()
        };
        assert_eq!(planned(&["cpu"]), ["cpu"]);
        assert_eq!(planned(&["phy"]), ["errors", "requests"]);
        assert_eq!(planned(&["dropped"]), [""; 0]);
        assert!(tables.planned("other", &TablesBySchema::new()).is_empty());
    }

    #[test]
    fn only_changes_that_keep_the_data_importable_are_accepted() {
        let before = tables(DDL);
        let check = |from: &str, to: &str| {
            assert!(DDL.contains(from), "{from}");
            before
                .check_changes(&tables(&DDL.replace(from, to)))
                .map_err(|error| error.to_string())
        };
        check(
            "CREATE VIEW",
            "CREATE TABLE t (ts TIMESTAMP TIME INDEX); CREATE VIEW",
        )
        .unwrap();
        check(
            r#""cpu" (host STRING PRIMARY KEY,"#,
            r#""cpu" (host STRING, dc STRING, n INT NOT NULL DEFAULT 0, PRIMARY KEY (host, dc),"#,
        )
        .unwrap();

        let error = check(r#""cpu""#, r#""cpu2""#).unwrap_err();
        assert!(
            error.contains("public.cpu was dropped or renamed"),
            "{error}"
        );
        for changed in [
            r#""cpu" (dc STRING PRIMARY KEY,"#,
            r#""cpu" (host INT PRIMARY KEY,"#,
            r#""cpu" (host STRING PRIMARY KEY, dc STRING NOT NULL,"#,
        ] {
            let error = check(r#""cpu" (host STRING PRIMARY KEY,"#, changed).unwrap_err();
            assert!(
                error.contains("the definition of public.cpu changed"),
                "{error}"
            );
        }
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
