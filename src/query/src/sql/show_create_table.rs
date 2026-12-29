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

//! Implementation of `SHOW CREATE TABLE` statement.

use std::collections::HashMap;

use arrow_schema::extension::ExtensionType;
use common_meta::SchemaOptions;
use common_query::native_histogram::is_native_histogram_value_type;
use datatypes::data_type::ConcreteDataType;
use datatypes::extension::json::{Json2ExtensionType, parse_legacy_json2_settings};
use datatypes::schema::{
    COLUMN_FULLTEXT_OPT_KEY_ANALYZER, COLUMN_FULLTEXT_OPT_KEY_BACKEND,
    COLUMN_FULLTEXT_OPT_KEY_CASE_SENSITIVE, COLUMN_FULLTEXT_OPT_KEY_FALSE_POSITIVE_RATE,
    COLUMN_FULLTEXT_OPT_KEY_GRANULARITY, COLUMN_FULLTEXT_OPT_KEY_POSITIONS,
    COLUMN_SKIPPING_INDEX_OPT_KEY_FALSE_POSITIVE_RATE, COLUMN_SKIPPING_INDEX_OPT_KEY_GRANULARITY,
    COLUMN_SKIPPING_INDEX_OPT_KEY_TYPE, COMMENT_KEY, ColumnDefaultConstraint, ColumnSchema,
    FulltextBackend, SchemaRef,
};
use datatypes::types::JsonFormat;
use snafu::ResultExt;
use sql::ast::{ColumnDef, ColumnOption, ColumnOptionDef, DataType, Expr, Ident, ObjectName};
use sql::dialect::GreptimeDbDialect;
use sql::parser::ParserContext;
use sql::statements::create::{Column, ColumnExtensions, CreateTable, TableConstraint};
use sql::statements::{self, OptionMap, concrete_data_type_to_sql_data_type};
use store_api::metric_engine_consts::{
    LOGICAL_TABLE_METADATA_KEY, PHYSICAL_TABLE_METADATA_KEY, is_metric_engine,
    is_metric_engine_internal_column,
};
use table::metadata::{TableInfoRef, TableMeta};
use table::requests::{
    COMMENT_KEY as TABLE_COMMENT_KEY, FILE_TABLE_META_KEY, RELATIONAL_CONNECTION_KEY,
    RELATIONAL_META_KEY, RELATIONAL_REMOTE_TABLE_KEY, RelationalOptions, SKIP_WAL_KEY, TTL_KEY,
    WRITE_BUFFER_SIZE_KEY, canonical_storage_key,
};

use crate::error::{
    ConvertSqlTypeSnafu, ConvertSqlValueSnafu, GetFulltextOptionsSnafu,
    GetSkippingIndexOptionsSnafu, Result, SqlSnafu,
};

fn is_metric_logical_table(table_meta: &TableMeta) -> bool {
    is_metric_engine(&table_meta.engine)
        && table_meta
            .options
            .extra_options
            .contains_key(LOGICAL_TABLE_METADATA_KEY)
}

fn is_metric_physical_table(table_meta: &TableMeta) -> bool {
    is_metric_engine(&table_meta.engine)
        && table_meta
            .options
            .extra_options
            .contains_key(PHYSICAL_TABLE_METADATA_KEY)
}

/// Generates CREATE TABLE options from given table metadata and schema-level options.
pub fn create_sql_options(
    table_meta: &TableMeta,
    schema_options: Option<SchemaOptions>,
) -> OptionMap {
    let table_opts = &table_meta.options;
    let logical_metric = is_metric_logical_table(table_meta);
    let mut options = OptionMap::default();
    if let Some(write_buffer_size) = table_opts.write_buffer_size {
        options.insert(
            WRITE_BUFFER_SIZE_KEY.to_string(),
            write_buffer_size.to_string(),
        );
    }
    // Logical metric tables do not store retention. Omit a retention TTL,
    // including the database TTL fallback, so exported DDL can be replayed.
    // Keep an explicit `ttl=instant`, which selects flow-only ingestion.
    if let Some(ttl) = table_opts.ttl {
        if !logical_metric || ttl.is_instant() {
            options.insert(TTL_KEY.to_string(), ttl.to_string());
        }
    } else if !logical_metric
        && let Some(database_ttl) = schema_options
            .as_ref()
            .and_then(|o| o.ttl)
            .map(|ttl| ttl.to_string())
    {
        options.insert(TTL_KEY.to_string(), database_ttl);
    }
    for (k, v) in table_opts.extra_options.iter().filter(|(k, _)| {
        k != &FILE_TABLE_META_KEY && k != &RELATIONAL_META_KEY && canonical_storage_key(k).is_none()
    }) {
        options.insert(k.clone(), v.clone());
    }
    if let Some(encoded) = table_opts.extra_options.get(RELATIONAL_META_KEY)
        && let Ok(opts) = serde_json::from_str::<RelationalOptions>(encoded)
    {
        options.insert(RELATIONAL_CONNECTION_KEY.to_string(), opts.connection);
        options.insert(RELATIONAL_REMOTE_TABLE_KEY.to_string(), opts.remote_table);
    }
    if table_opts.skip_wal {
        options.insert(SKIP_WAL_KEY.to_string(), true.to_string());
    }
    options
}

#[inline]
fn column_option_def(option: ColumnOption) -> ColumnOptionDef {
    ColumnOptionDef { name: None, option }
}

fn create_column(column_schema: &ColumnSchema, quote_style: char) -> Result<Column> {
    let name = &column_schema.name;
    let mut options = Vec::with_capacity(2);
    let mut extensions = ColumnExtensions::default();

    if column_schema.is_nullable() {
        options.push(column_option_def(ColumnOption::Null));
    } else {
        options.push(column_option_def(ColumnOption::NotNull));
    }

    if let Some(c) = column_schema.default_constraint() {
        let expr = match c {
            ColumnDefaultConstraint::Value(v) => Expr::Value(
                statements::value_to_sql_value(v)
                    .with_context(|_| ConvertSqlValueSnafu { value: v.clone() })?
                    .into(),
            ),
            ColumnDefaultConstraint::Function(expr) => {
                ParserContext::parse_function(expr, &GreptimeDbDialect {}).context(SqlSnafu)?
            }
        };

        options.push(column_option_def(ColumnOption::Default(expr)));
    }

    if let Some(c) = column_schema.metadata().get(COMMENT_KEY) {
        options.push(column_option_def(ColumnOption::Comment(c.clone())));
    }

    if let Some(opt) = column_schema
        .fulltext_options()
        .context(GetFulltextOptionsSnafu)?
        && opt.enable
    {
        let mut map = HashMap::from([
            (
                COLUMN_FULLTEXT_OPT_KEY_ANALYZER.to_string(),
                opt.analyzer.to_string(),
            ),
            (
                COLUMN_FULLTEXT_OPT_KEY_CASE_SENSITIVE.to_string(),
                opt.case_sensitive.to_string(),
            ),
            (
                COLUMN_FULLTEXT_OPT_KEY_BACKEND.to_string(),
                opt.backend.to_string(),
            ),
        ]);
        if opt.backend == FulltextBackend::Bloom {
            map.insert(
                COLUMN_FULLTEXT_OPT_KEY_GRANULARITY.to_string(),
                opt.granularity.to_string(),
            );
            map.insert(
                COLUMN_FULLTEXT_OPT_KEY_FALSE_POSITIVE_RATE.to_string(),
                opt.false_positive_rate().to_string(),
            );
        }
        if opt.positions {
            map.insert(
                COLUMN_FULLTEXT_OPT_KEY_POSITIONS.to_string(),
                opt.positions.to_string(),
            );
        }
        extensions.fulltext_index_options = Some(map.into());
    }

    if let Some(opt) = column_schema
        .skipping_index_options()
        .context(GetSkippingIndexOptionsSnafu)?
    {
        let map = HashMap::from([
            (
                COLUMN_SKIPPING_INDEX_OPT_KEY_GRANULARITY.to_string(),
                opt.granularity.to_string(),
            ),
            (
                COLUMN_SKIPPING_INDEX_OPT_KEY_FALSE_POSITIVE_RATE.to_string(),
                opt.false_positive_rate().to_string(),
            ),
            (
                COLUMN_SKIPPING_INDEX_OPT_KEY_TYPE.to_string(),
                opt.index_type.to_string(),
            ),
        ]);
        extensions.skipping_index_options = Some(map.into());
    }

    extensions.path_index_options = column_schema.path_index_options()?;

    #[cfg(feature = "enterprise")]
    {
        extensions.hll_precision = column_schema
            .hll_options()?
            .map(|options| options.precision);
        extensions.kll_capacity = column_schema.kll_options()?.map(|options| options.capacity);
        extensions.mg_capacity = column_schema.mg_options()?.map(|options| options.capacity);
    }

    if column_schema.is_inverted_indexed() {
        extensions.inverted_index_options = Some(HashMap::new().into());
    }

    if let Some(opt) = column_schema.compression_options()? {
        extensions.compression_options = Some(opt.to_options_map().into());
    }

    let mut data_type = concrete_data_type_to_sql_data_type(&column_schema.data_type)
        .with_context(|_| ConvertSqlTypeSnafu {
            datatype: column_schema.data_type.clone(),
        })?;

    if matches!(
        &column_schema.data_type,
        datatypes::data_type::ConcreteDataType::Json(json_type)
            if matches!(json_type.format, JsonFormat::Json2(_))
    ) {
        data_type = DataType::Custom(ObjectName::from(vec![Ident::new("JSON2")]), vec![]);
    }

    let settings = if let Some(extension) = column_schema.extension_type::<Json2ExtensionType>()? {
        Some(extension.metadata().json_settings().clone())
    } else {
        parse_legacy_json2_settings(column_schema.metadata())?
    };
    if let Some(settings) = settings {
        extensions.set_json_settings(settings).context(SqlSnafu)?;
    }

    Ok(Column {
        column_def: ColumnDef {
            name: Ident::with_quote(quote_style, name),
            data_type,
            options,
        },
        extensions,
    })
}

/// Returns the primary key columns for `SHOW CREATE TABLE` statement.
///
/// For metric engine, it will only return the primary key columns that are not internal columns.
pub fn primary_key_columns_for_show_create<'a>(
    table_meta: &'a TableMeta,
    engine: &str,
) -> Vec<&'a String> {
    let is_metric_engine = is_metric_engine(engine);
    if is_metric_engine {
        table_meta
            .row_key_column_names()
            .filter(|name| !is_metric_engine_internal_column(name))
            .collect()
    } else {
        table_meta.row_key_column_names().collect()
    }
}

fn create_table_constraints(
    engine: &str,
    schema: &SchemaRef,
    table_meta: &TableMeta,
    quote_style: char,
) -> Vec<TableConstraint> {
    let mut constraints = Vec::with_capacity(2);
    if let Some(timestamp_column) = schema.timestamp_column() {
        let column_name = &timestamp_column.name;
        constraints.push(TableConstraint::TimeIndex {
            column: Ident::with_quote(quote_style, column_name),
        });
    }
    let visible_keys = primary_key_columns_for_show_create(table_meta, engine);
    if !visible_keys.is_empty() {
        let columns = visible_keys
            .into_iter()
            .map(|name| Ident::with_quote(quote_style, name))
            .collect();
        constraints.push(TableConstraint::PrimaryKey { columns });
    }

    constraints
}

/// Create a CreateTable statement from table info.
pub fn create_table_stmt(
    table_info: &TableInfoRef,
    schema_options: Option<SchemaOptions>,
    quote_style: char,
) -> Result<CreateTable> {
    let table_meta = &table_info.meta;
    let table_name = &table_info.name;
    let schema = &table_info.meta.schema;
    let is_metric_engine = is_metric_engine(&table_meta.engine);
    // Physical metric tables that carry both a Float64 field and the native histogram
    // Struct omit the histogram column in `SHOW CREATE TABLE` because SQL DDL has no
    // Struct column syntax yet; replaying the emitted 1-field DDL remains valid and
    // MetricEngine still adds the histogram field when a histogram logical table is created.
    let omit_physical_native_histogram = is_metric_physical_table(table_meta)
        && schema
            .column_schemas()
            .iter()
            .any(|c| c.data_type == ConcreteDataType::float64_datatype());
    let columns = schema
        .column_schemas()
        .iter()
        .filter_map(|c| {
            if (is_metric_engine && is_metric_engine_internal_column(&c.name))
                || (omit_physical_native_histogram && is_native_histogram_value_type(&c.data_type))
            {
                None
            } else {
                Some(create_column(c, quote_style))
            }
        })
        .collect::<Result<Vec<_>>>()?;

    let constraints = create_table_constraints(&table_meta.engine, schema, table_meta, quote_style);

    let mut options = create_sql_options(table_meta, schema_options);
    if let Some(comment) = &table_info.desc
        && options.get(TABLE_COMMENT_KEY).is_none()
    {
        options.insert(format!("'{TABLE_COMMENT_KEY}'"), comment.clone());
    }

    Ok(CreateTable {
        if_not_exists: true,
        table_id: table_info.ident.table_id,
        name: ObjectName::from(vec![Ident::with_quote(quote_style, table_name)]),
        columns,
        engine: table_meta.engine.clone(),
        constraints,
        options,
        partitions: None,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use common_time::timestamp::TimeUnit;
    use datatypes::extension::json::JsonExtensionType;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{
        FulltextOptions, PATH_INDEX_KEY, Schema, SchemaRef, SkippingIndexOptions,
    };
    use sql::parser::ParseOptions;
    use sql::statements::column_to_schema;
    use sql::statements::statement::Statement;
    use table::metadata::*;
    use table::requests::{
        FILE_TABLE_FORMAT_KEY, FILE_TABLE_LOCATION_KEY, FILE_TABLE_META_KEY,
        RELATIONAL_CONNECTION_KEY, RELATIONAL_REMOTE_TABLE_KEY, TableOptions,
    };

    use super::*;

    #[cfg(feature = "enterprise")]
    #[test]
    fn show_create_column_preserves_sketches() {
        use datatypes::schema::{HLL_KEY, KLL_KEY, MG_KEY};

        let column = ColumnSchema::new("tag", ConcreteDataType::uint32_datatype(), false)
            .with_metadata(HashMap::from([
                (HLL_KEY.to_owned(), r#"{"precision":12}"#.to_owned()),
                (KLL_KEY.to_owned(), r#"{"capacity":128}"#.to_owned()),
                (MG_KEY.to_owned(), r#"{"capacity":32}"#.to_owned()),
            ]));
        let sql = create_column(&column, '"').unwrap().to_string();
        assert!(sql.ends_with(
            " HLL INDEX WITH(precision=12) MG INDEX WITH(capacity=32) KLL INDEX WITH(capacity=128)"
        ));
    }

    #[test]
    fn test_show_create_table_sql() {
        let schema = vec![
            ColumnSchema::new("id", ConcreteDataType::uint32_datatype(), true)
                .with_skipping_options(SkippingIndexOptions {
                    granularity: 4096,
                    ..Default::default()
                })
                .unwrap(),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true)
                .with_inverted_index(true),
            ColumnSchema::new("cpu", ConcreteDataType::float64_datatype(), true),
            ColumnSchema::new("disk", ConcreteDataType::float32_datatype(), true),
            ColumnSchema::new("msg", ConcreteDataType::string_datatype(), true)
                .with_fulltext_options(FulltextOptions {
                    enable: true,
                    ..Default::default()
                })
                .unwrap(),
            ColumnSchema::new("embedding", ConcreteDataType::vector_datatype(4), true),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_datatype(TimeUnit::Millisecond),
                false,
            )
            .with_default_constraint(Some(ColumnDefaultConstraint::Function(String::from(
                "current_timestamp()",
            ))))
            .unwrap()
            .with_time_index(true),
        ];

        let table_schema = SchemaRef::new(Schema::new(schema));
        let table_name = "system_metrics";
        let schema_name = "public".to_string();
        let catalog_name = "greptime".to_string();

        let mut options = table::requests::TableOptions {
            ttl: Some(Duration::from_secs(30).into()),
            skip_wal: true,
            ..Default::default()
        };

        let _ = options
            .extra_options
            .insert("compaction.type".to_string(), "twcs".to_string());

        let meta = TableMetaBuilder::empty()
            .schema(table_schema)
            .primary_key_indices(vec![0, 1])
            .value_indices(vec![2, 3])
            .engine("mito".to_string())
            .next_column_id(0)
            .options(options)
            .created_on(Default::default())
            .build()
            .unwrap();

        let info = Arc::new(
            TableInfoBuilder::default()
                .table_id(1024)
                .table_version(0 as TableVersion)
                .name(table_name)
                .schema_name(schema_name)
                .catalog_name(catalog_name)
                .desc(None)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap(),
        );

        let stmt = create_table_stmt(&info, None, '"').unwrap();

        let sql = format!("\n{}", stmt);
        assert_eq!(
            r#"
CREATE TABLE IF NOT EXISTS "system_metrics" (
  "id" INT UNSIGNED NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '4096', type = 'BLOOM'),
  "host" STRING NULL INVERTED INDEX,
  "cpu" DOUBLE NULL,
  "disk" FLOAT NULL,
  "msg" STRING NULL FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false', false_positive_rate = '0.01', granularity = '10240'),
  "embedding" VECTOR(4) NULL,
  "ts" TIMESTAMP(3) NOT NULL DEFAULT current_timestamp(),
  TIME INDEX ("ts"),
  PRIMARY KEY ("id", "host")
)
ENGINE=mito
WITH(
  'compaction.type' = 'twcs',
  skip_wal = 'true',
  ttl = '30s'
)"#,
            sql
        );

        let mut table_meta = info.meta.clone();
        table_meta.options.skip_wal = false;
        table_meta
            .options
            .extra_options
            .insert(SKIP_WAL_KEY.to_string(), false.to_string());
        assert_eq!(
            Some("false"),
            create_sql_options(&table_meta, None).get(SKIP_WAL_KEY)
        );

        let mut schema_options = SchemaOptions::default();
        schema_options
            .extra_options
            .insert(SKIP_WAL_KEY.to_string(), true.to_string());
        assert_eq!(
            Some("false"),
            create_sql_options(&table_meta, Some(schema_options)).get(SKIP_WAL_KEY)
        );
    }

    #[test]
    fn test_show_create_json2_path_index_roundtrip() {
        let sql = "CREATE TABLE logs (payload JSON2(max_auto_expanded_paths = 0, service.name STRING SKIPPING INDEX WITH (granularity = '8', false_positive_rate = '0.05'), PATHS INDEX WITH (granularity = '64')) SKIPPING INDEX WITH (granularity = '16', false_positive_rate = '0.04'), plain_json JSON2, implicit_path JSON2(PATHS INDEX), plain_skip STRING SKIPPING INDEX WITH (granularity = '32', false_positive_rate = '0.03'), ts TIMESTAMP TIME INDEX)";
        let Statement::CreateTable(original) =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap()
                .pop()
                .unwrap()
        else {
            unreachable!()
        };
        let mut columns: Vec<_> = original
            .columns
            .iter()
            .map(|column| column_to_schema(column, "ts", None).unwrap())
            .collect();
        let path_options = original.columns[0]
            .extensions
            .path_index_options
            .clone()
            .unwrap();
        assert_ne!(path_options, SkippingIndexOptions::default());
        let json_settings = original.columns[0]
            .extensions
            .build_json_settings()
            .unwrap()
            .unwrap();
        assert_eq!(
            Some(path_options.clone()),
            columns[0].path_index_options().unwrap()
        );
        let payload_skipping = SkippingIndexOptions::new(16, 0.04, Default::default()).unwrap();
        assert_eq!(
            Some(payload_skipping.clone()),
            columns[0].skipping_index_options().unwrap()
        );
        assert_eq!(None, columns[1].path_index_options().unwrap());
        assert_eq!(
            Some(SkippingIndexOptions::default()),
            columns[2].path_index_options().unwrap()
        );
        let skipping_options = columns[3].skipping_index_options().unwrap().unwrap();
        assert_eq!(None, columns[3].path_index_options().unwrap());
        assert_eq!(1, json_settings.type_hints().len());
        assert_eq!(
            Some(SkippingIndexOptions::new(8, 0.05, Default::default()).unwrap()),
            json_settings.type_hints()[0].skipping_index
        );
        assert_eq!(
            &json_settings,
            columns[0]
                .extension_type::<Json2ExtensionType>()
                .unwrap()
                .unwrap()
                .metadata()
                .json_settings()
        );

        columns[0]
            .mut_metadata()
            .insert(PATH_INDEX_KEY.to_string(), "invalid".to_string());
        assert!(create_column(&columns[0], '"').is_err());
        columns[0] = columns[0]
            .clone()
            .with_path_index_options(path_options.clone())
            .unwrap();

        let meta = TableMetaBuilder::empty()
            .schema(SchemaRef::new(Schema::new(columns)))
            .primary_key_indices(vec![])
            .engine("mito".to_string())
            .next_column_id(5)
            .options(Default::default())
            .created_on(Default::default())
            .build()
            .unwrap();
        let info = Arc::new(
            TableInfoBuilder::default()
                .table_id(1024)
                .name("logs")
                .catalog_name("greptime")
                .schema_name("public")
                .table_version(0)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap(),
        );
        let shown = create_table_stmt(&info, None, '"').unwrap().to_string();
        assert!(
            shown.contains("PATHS INDEX WITH (granularity = '64')"),
            "{shown}"
        );
        let Statement::CreateTable(reparsed) = ParserContext::create_with_dialect(
            &shown,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap()
        .pop()
        .unwrap() else {
            unreachable!()
        };
        let payload = column_to_schema(&reparsed.columns[0], "ts", None).unwrap();
        let plain = column_to_schema(&reparsed.columns[1], "ts", None).unwrap();
        let implicit_path = column_to_schema(&reparsed.columns[2], "ts", None).unwrap();
        let plain_skip = column_to_schema(&reparsed.columns[3], "ts", None).unwrap();
        assert_eq!(Some(path_options), payload.path_index_options().unwrap());
        assert_eq!(
            Some(payload_skipping),
            payload.skipping_index_options().unwrap()
        );
        assert_eq!(None, plain.path_index_options().unwrap());
        assert_eq!(
            Some(SkippingIndexOptions::default()),
            implicit_path.path_index_options().unwrap()
        );
        assert_eq!(None, plain_skip.path_index_options().unwrap());
        assert_eq!(
            Some(skipping_options),
            plain_skip.skipping_index_options().unwrap()
        );
        assert_eq!(
            &json_settings,
            payload
                .extension_type::<Json2ExtensionType>()
                .unwrap()
                .unwrap()
                .metadata()
                .json_settings()
        );
    }

    #[test]
    fn test_show_create_legacy_json_with_json_extension() {
        let mut json_column = ColumnSchema::new("j", ConcreteDataType::json_datatype(), true);
        json_column.with_extension_type(&JsonExtensionType);

        let table_schema = SchemaRef::new(Schema::new(vec![
            json_column,
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_datatype(TimeUnit::Millisecond),
                false,
            )
            .with_time_index(true),
        ]));
        let table_name = "legacy_json";
        let meta = TableMetaBuilder::empty()
            .schema(table_schema)
            .primary_key_indices(vec![])
            .value_indices(vec![0])
            .engine("mito".to_string())
            .next_column_id(0)
            .options(Default::default())
            .created_on(Default::default())
            .build()
            .unwrap();

        let info = Arc::new(
            TableInfoBuilder::default()
                .table_id(1024)
                .table_version(0 as TableVersion)
                .name(table_name)
                .schema_name("public")
                .catalog_name("greptime")
                .desc(None)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap(),
        );

        let stmt = create_table_stmt(&info, None, '"').unwrap();
        let sql = format!("\n{}", stmt);
        assert_eq!(
            r#"
CREATE TABLE IF NOT EXISTS "legacy_json" (
  "j" JSON NULL,
  "ts" TIMESTAMP(3) NOT NULL,
  TIME INDEX ("ts")
)
ENGINE=mito
"#,
            sql
        );
    }

    #[test]
    fn test_show_create_external_table_sql() {
        let schema = vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("cpu", ConcreteDataType::float64_datatype(), true),
        ];
        let table_schema = SchemaRef::new(Schema::new(schema));
        let table_name = "system_metrics";
        let schema_name = "public".to_string();
        let catalog_name = "greptime".to_string();
        let mut options: TableOptions = Default::default();
        let _ = options
            .extra_options
            .insert(FILE_TABLE_LOCATION_KEY.to_string(), "foo.csv".to_string());
        let _ = options.extra_options.insert(
            FILE_TABLE_META_KEY.to_string(),
            "{{\"files\":[\"foo.csv\"]}}".to_string(),
        );
        let _ = options
            .extra_options
            .insert(FILE_TABLE_FORMAT_KEY.to_string(), "csv".to_string());
        let meta = TableMetaBuilder::empty()
            .schema(table_schema)
            .primary_key_indices(vec![])
            .engine("file".to_string())
            .next_column_id(0)
            .options(options)
            .created_on(Default::default())
            .build()
            .unwrap();

        let info = Arc::new(
            TableInfoBuilder::default()
                .table_id(1024)
                .table_version(0 as TableVersion)
                .name(table_name)
                .schema_name(schema_name)
                .catalog_name(catalog_name)
                .desc(None)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap(),
        );

        let stmt = create_table_stmt(&info, None, '"').unwrap();

        let sql = format!("\n{}", stmt);
        assert_eq!(
            r#"
CREATE EXTERNAL TABLE IF NOT EXISTS "system_metrics" (
  "host" STRING NULL,
  "cpu" DOUBLE NULL,

)
ENGINE=file
WITH(
  format = 'csv',
  location = 'foo.csv'
)"#,
            sql
        );
    }

    #[test]
    fn test_show_create_table_redacts_relational_meta() {
        let table_schema = SchemaRef::new(Schema::new(vec![]));
        let mut options: TableOptions = Default::default();
        let _ = options.extra_options.insert(
            RELATIONAL_META_KEY.to_string(),
            "{\"connection\":\"mysql://user:secret@127.0.0.1:3306/db\",\"remote_table\":\"sample\"}"
                .to_string(),
        );
        let _ = options
            .extra_options
            .insert(FILE_TABLE_LOCATION_KEY.to_string(), "foo.csv".to_string());
        let meta = TableMetaBuilder::empty()
            .schema(table_schema)
            .primary_key_indices(vec![])
            .engine("relational".to_string())
            .next_column_id(0)
            .options(options)
            .created_on(Default::default())
            .build()
            .unwrap();

        let opts = create_sql_options(&meta, None);
        let str_map = opts.to_str_map();
        assert!(!str_map.contains_key(RELATIONAL_META_KEY));
        assert!(str_map.contains_key(FILE_TABLE_LOCATION_KEY));
        assert!(str_map.contains_key(RELATIONAL_CONNECTION_KEY));
        assert_eq!(str_map.get(RELATIONAL_REMOTE_TABLE_KEY), Some(&"sample"));
    }

    #[test]
    fn test_show_create_external_relational_table_sql() {
        let table_schema = SchemaRef::new(Schema::new(vec![]));
        let table_name = "system_metrics";
        let mut options: TableOptions = Default::default();
        let _ = options.extra_options.insert(
            RELATIONAL_META_KEY.to_string(),
            "{\"connection\":\"mysql://user:secret@127.0.0.1:3306/db\",\"remote_table\":\"sample\"}"
                .to_string(),
        );
        let meta = TableMetaBuilder::empty()
            .schema(table_schema)
            .primary_key_indices(vec![])
            .engine("relational".to_string())
            .next_column_id(0)
            .options(options)
            .created_on(Default::default())
            .build()
            .unwrap();

        let info = Arc::new(
            TableInfoBuilder::default()
                .table_id(1024)
                .table_version(0 as TableVersion)
                .name(table_name)
                .schema_name("public".to_string())
                .catalog_name("greptime".to_string())
                .desc(None)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap(),
        );

        let stmt = create_table_stmt(&info, None, '"').unwrap();
        let sql = format!("{stmt}");
        assert!(sql.contains("CREATE EXTERNAL TABLE"));
        assert!(sql.contains("ENGINE=relational"));
        assert!(sql.contains("connection = '******'"));
        assert!(sql.contains("remote_table = 'sample'"));
        assert!(!sql.contains("secret"));
    }

    #[test]
    fn test_show_create_omits_stored_retention_ttl_on_logical_table() {
        use store_api::metric_engine_consts::{LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME};

        // Logical tables created before retention was moved to the physical
        // table still carry it in their metadata.
        let schema = SchemaRef::new(Schema::new(vec![
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_datatype(TimeUnit::Millisecond),
                false,
            )
            .with_time_index(true),
        ]));
        let mut options = TableOptions {
            ttl: Some(Duration::from_secs(86_400).into()),
            ..Default::default()
        };
        options
            .extra_options
            .insert(LOGICAL_TABLE_METADATA_KEY.to_string(), "phy".to_string());
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![])
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id(1)
            .options(options)
            .created_on(Default::default())
            .build()
            .unwrap();

        let options = create_sql_options(&meta, None);
        assert!(options.get(TTL_KEY).is_none());
    }

    #[test]
    fn test_show_create_omits_native_histogram_on_two_field_physical_table() {
        use common_query::native_histogram::native_histogram_value_type;
        use common_query::prelude::{
            greptime_native_histogram, greptime_timestamp, greptime_value,
        };
        use store_api::metric_engine_consts::{
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, METRIC_ENGINE_NAME,
        };

        let schema = SchemaRef::new(Schema::new(vec![
            ColumnSchema::new(
                greptime_timestamp(),
                ConcreteDataType::timestamp_datatype(TimeUnit::Millisecond),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new(greptime_value(), ConcreteDataType::float64_datatype(), true),
            ColumnSchema::new(
                greptime_native_histogram(),
                native_histogram_value_type().clone(),
                true,
            ),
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
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
        ]));
        let mut options = TableOptions::default();
        options
            .extra_options
            .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), "true".to_string());
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![3, 4, 5])
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id(6)
            .options(options)
            .created_on(Default::default())
            .build()
            .unwrap();
        let info = Arc::new(
            TableInfoBuilder::default()
                .table_id(1024)
                .name("greptime_physical_table")
                .catalog_name("greptime")
                .schema_name("public")
                .table_version(0)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap(),
        );

        let stmt = create_table_stmt(&info, None, '"').unwrap();
        let sql = format!("{stmt}");
        assert!(sql.contains("\"greptime_value\" DOUBLE NULL"), "{sql}");
        assert!(sql.contains("\"host\" STRING NULL"), "{sql}");
        assert!(!sql.contains(greptime_native_histogram()), "{sql}");
        assert!(!sql.contains(DATA_SCHEMA_TABLE_ID_COLUMN_NAME), "{sql}");
    }

    #[test]
    fn test_create_sql_options_skips_legacy_mixed_case_storage_keys() {
        let schema = SchemaRef::new(Schema::new(vec![
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("v", ConcreteDataType::int32_datatype(), true),
        ]));
        let mut options = TableOptions::default();
        options
            .extra_options
            .insert("TTL".to_string(), "instant".to_string());
        options
            .extra_options
            .insert("append_mode".to_string(), "true".to_string());
        options
            .extra_options
            .insert("Extension.Key".to_string(), "KeepCase".to_string());
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![])
            .engine("mito".to_string())
            .next_column_id(2)
            .options(options)
            .created_on(Default::default())
            .build()
            .unwrap();
        let info = Arc::new(
            TableInfoBuilder::default()
                .table_id(1024)
                .name("legacy_src")
                .catalog_name("greptime")
                .schema_name("public")
                .table_version(0)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap(),
        );

        let stmt = create_table_stmt(&info, None, '"').unwrap();
        let opts = stmt.options.to_str_map();
        assert!(!opts.contains_key("TTL"));
        assert!(!opts.contains_key(TTL_KEY));
        assert_eq!(opts.get("append_mode"), Some(&"true"));
        assert_eq!(opts.get("Extension.Key"), Some(&"KeepCase"));
    }
}
