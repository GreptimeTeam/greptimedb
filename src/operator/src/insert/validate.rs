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

use ahash::{HashMap, HashSet, HashSetExt};
use api::helper::ColumnDataTypeWrapper;
use api::v1::alter_table_expr::Kind;
use api::v1::{
    AlterTableExpr, ColumnDataTypeExtension, ColumnDef, ColumnSchema, CreateTableExpr, Rows,
    SemanticType,
};
use common_query::native_histogram::is_native_histogram_value_type;
use datatypes::data_type::ConcreteDataType;
use snafu::{OptionExt, ensure};
use store_api::metric_engine_consts::LOGICAL_TABLE_METADATA_KEY;
use store_api::mito_engine_options::TTL_KEY;
use table::metadata::TableInfo;

use crate::error::{InvalidInsertRequestSnafu, Result};
use crate::insert;
use crate::req_convert::insert::value_matches_type;

/// Checks the write against the catalog before automatic DDL changes the table.
pub(crate) fn validate_rows_for_existing_table(
    rows: &Rows,
    table_info: &TableInfo,
    can_alter: bool,
) -> Result<()> {
    let table = &table_info.name;
    let meta = &table_info.meta;
    let logical = meta
        .options
        .extra_options
        .contains_key(LOGICAL_TABLE_METADATA_KEY);
    let columns = meta.schema.column_schemas();
    let semantic = |idx: usize| {
        if columns[idx].is_time_index() {
            SemanticType::Timestamp
        } else if meta.primary_key_indices.contains(&idx) {
            SemanticType::Tag
        } else {
            SemanticType::Field
        }
    };
    let nullable =
        |idx: usize| columns[idx].is_nullable() || (logical && semantic(idx) == SemanticType::Tag);
    let required = columns
        .iter()
        .enumerate()
        .filter(|(idx, target)| !nullable(*idx) && target.default_constraint().is_none())
        .map(|(_, target)| target.name.as_str());
    let instant = table_info.is_ttl_instant_table();
    validate_rows(
        rows,
        table,
        can_alter,
        instant,
        required,
        None,
        |col, dt, actual| {
            let name = &col.column_name;
            let Some(idx) = meta.schema.column_index_by_name(name) else {
                return Ok(None);
            };
            let expected = semantic(idx);
            let ty = &columns[idx].data_type;
            ensure!(
                dt == ty,
                invalid(format!(
                    "Datatype differs for column '{name}' in table '{table}', expected {ty}"
                ))
            );
            ensure!(
                actual == expected,
                invalid(format!(
                    "Semantic type differs for column '{name}' in table '{table}', expected {expected:?}"
                ))
            );
            Ok(Some(nullable(idx)))
        },
    )
}

/// Checks requests before CREATE, allowing later requests to be renamed after catalog lookup.
pub(crate) fn validate_rows_for_pending_create(
    rows: &Rows,
    create_expr: &CreateTableExpr,
    extra_columns: &mut HashMap<String, (ConcreteDataType, SemanticType)>,
    can_alter: bool,
    align_timestamp: bool,
    check_column_names: bool,
    is_single_value: bool,
) -> Result<()> {
    let table = &create_expr.table_name;
    let options = &create_expr.table_options;
    let logical = options.contains_key(LOGICAL_TABLE_METADATA_KEY);
    let instant = options
        .get(TTL_KEY)
        .is_some_and(|v| v.eq_ignore_ascii_case("instant"));
    let nullable = |def: &ColumnDef| {
        def.is_nullable || (logical && def.semantic_type == SemanticType::Tag as i32)
    };
    let required = create_expr
        .column_defs
        .iter()
        .filter(|def| check_column_names && !nullable(def) && def.default_constraint.is_empty())
        .map(|def| def.name.as_str());
    validate_rows(
        rows,
        table,
        can_alter,
        instant,
        required,
        Some(extra_columns),
        |col, dt, semantic| {
            let name = &col.column_name;
            if !check_column_names {
                return Ok(Some(semantic != SemanticType::Timestamp));
            }
            let Some(def) = create_expr.column_defs.iter().find(|def| def.name == *name) else {
                return Ok(None);
            };
            let mismatch =
                |kind| invalid(format!("{kind} differs for column '{name}' in '{table}'"));
            ensure!(
                semantic as i32 == def.semantic_type,
                mismatch("Semantic type")
            );
            let matches = if align_timestamp && *name == create_expr.time_index {
                dt.is_timestamp()
            } else {
                *dt == def_type(def)?
            };
            ensure!(matches, mismatch("Datatype"));
            Ok(Some(nullable(def)))
        },
    )?;
    if is_single_value {
        let request_is_histogram = insert::single_request_field_column(&rows.schema)
            .is_some_and(insert::is_native_histogram_request_column);
        ensure!(
            request_is_histogram == has_single_histogram_field(&create_expr.column_defs)?,
            invalid(format!(
                "Table `{table}` cannot mix native histogram and float sample fields"
            ))
        );
    }
    Ok(())
}

/// Logical ALTER reads each table once, so combine compatible additions per table.
pub(crate) fn merge_alter_table_expr(
    alter_tables: &mut Vec<AlterTableExpr>,
    alter_expr: AlterTableExpr,
) -> Result<()> {
    let pending = alter_tables
        .iter_mut()
        .find(|pending| pending.table_name == alter_expr.table_name)
        .and_then(|pending| pending.kind.as_mut());
    if let Some(Kind::AddColumns(pending)) = pending
        && let Some(Kind::AddColumns(add_columns)) = alter_expr.kind
    {
        for column in add_columns.add_columns {
            let def = column
                .column_def
                .as_ref()
                .context(InvalidInsertRequestSnafu {
                    reason: "Missing column definition",
                })?;
            if let Some(previous) = pending
                .add_columns
                .iter()
                .filter_map(|c| c.column_def.as_ref())
                .find(|c| c.name == def.name)
            {
                ensure!(
                    def_type(previous)? == def_type(def)?
                        && previous.semantic_type == def.semantic_type,
                    invalid(format!(
                        "Conflicting definitions for column '{}' in table '{}'",
                        def.name, alter_expr.table_name
                    ))
                );
            } else {
                pending.add_columns.push(column);
            }
        }
    } else {
        alter_tables.push(alter_expr);
    }
    Ok(())
}

fn validate_rows<'a>(
    rows: &Rows,
    table: &str,
    can_alter: bool,
    instant: bool,
    required: impl Iterator<Item = &'a str>,
    mut extra_columns: Option<&mut HashMap<String, (ConcreteDataType, SemanticType)>>,
    mut column_nullable: impl FnMut(
        &ColumnSchema,
        &ConcreteDataType,
        SemanticType,
    ) -> Result<Option<bool>>,
) -> Result<()> {
    let width = rows.schema.len();
    for row in &rows.rows {
        let actual = row.values.len();
        ensure!(
            actual == width,
            invalid(format!(
                "Expected {width} values for table '{table}', got {actual}"
            ))
        );
    }

    let error =
        |msg: &str, name: &str| invalid(format!("{msg} column '{name}' for table '{table}'"));
    let mut seen_names = HashSet::with_capacity(width);
    let mut nullable_flags = Vec::with_capacity(width);
    for col in &rows.schema {
        let name = col.column_name.as_str();
        ensure!(seen_names.insert(name), error("Duplicate", name));
        let dt = datatype(name, col.datatype, col.datatype_extension.clone())?;
        let semantic = SemanticType::try_from(col.semantic_type)
            .map_err(|_| invalid(format!("Invalid semantic type for column '{name}'")).build())?;
        if let Some(nullable) = column_nullable(col, &dt, semantic)? {
            nullable_flags.push(nullable);
        } else {
            ensure!(can_alter, error("Unknown", name));
            ensure!(
                matches!(semantic, SemanticType::Tag | SemanticType::Field),
                invalid(format!(
                    "New column '{name}' for table '{table}' must be a tag or field"
                ))
            );
            if let Some(extras) = extra_columns.as_deref_mut() {
                if let Some((prev_dt, prev_semantic)) = extras.get(name) {
                    ensure!(
                        prev_dt == &dt && *prev_semantic == semantic,
                        invalid(format!(
                            "Conflicting definitions for column '{name}' in table '{table}'"
                        ))
                    );
                } else {
                    extras.insert(name.to_owned(), (dt, semantic));
                }
            }
            nullable_flags.push(true);
        }
    }

    // Schema-only requests can list just the additions. Instant rows never reach storage.
    if rows.rows.is_empty() || instant {
        return Ok(());
    }
    for name in required {
        ensure!(seen_names.contains(name), error("Missing required", name));
    }

    for row in &rows.rows {
        for ((col, nullable), value) in rows.schema.iter().zip(&nullable_flags).zip(&row.values) {
            let name = &col.column_name;
            if value.value_data.is_none() {
                ensure!(*nullable, error("Null supplied for non-nullable", name));
            } else {
                ensure!(
                    value_matches_type(value, col.datatype, col.datatype_extension.as_ref()),
                    error("Value datatype differs for", name)
                );
            }
        }
    }
    Ok(())
}

fn has_single_histogram_field(columns: &[ColumnDef]) -> Result<bool> {
    let mut fields = columns
        .iter()
        .filter(|def| def.semantic_type == SemanticType::Field as i32);
    let Some(field) = fields.next() else {
        return Ok(false);
    };
    Ok(fields.next().is_none() && is_native_histogram_value_type(&def_type(field)?))
}

fn def_type(def: &ColumnDef) -> Result<ConcreteDataType> {
    datatype(&def.name, def.data_type, def.datatype_extension.clone())
}

fn datatype(name: &str, ty: i32, ext: Option<ColumnDataTypeExtension>) -> Result<ConcreteDataType> {
    ColumnDataTypeWrapper::try_new(ty, ext)
        .and_then(ConcreteDataType::try_from)
        .map_err(|_| invalid(format!("Invalid datatype for column '{name}'")).build())
}

fn invalid(reason: String) -> InvalidInsertRequestSnafu<String> {
    InvalidInsertRequestSnafu { reason }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::column_data_type_extension::TypeExt;
    use api::v1::column_def::try_as_column_def;
    use api::v1::helper::{field_column_schema, tag_column_schema, time_index_column_schema};
    use api::v1::value::ValueData;
    use api::v1::{AddColumn, AddColumns, ColumnDataType, JsonTypeExtension, Row, Value};
    use common_time::ttl::TimeToLive;
    use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema as TableColumn, Schema};
    use table::metadata::{TableInfoBuilder, TableMetaBuilder};

    use super::*;

    fn table() -> TableInfo {
        let schema = Schema::new(vec![
            TableColumn::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            )
            .with_time_index(true),
            TableColumn::new("t", ConcreteDataType::string_datatype(), true),
            TableColumn::new("source", ConcreteDataType::string_datatype(), false)
                .with_default_constraint(Some(ColumnDefaultConstraint::Value("logs".into())))
                .unwrap(),
        ]);
        let meta = TableMetaBuilder::empty()
            .schema(Arc::new(schema))
            .primary_key_indices(vec![])
            .engine("mito")
            .next_column_id(3)
            .build()
            .unwrap();
        TableInfoBuilder::default()
            .name("bug_t")
            .meta(meta)
            .build()
            .unwrap()
    }

    fn timestamp(name: &str) -> ColumnSchema {
        time_index_column_schema(name, ColumnDataType::TimestampNanosecond)
    }

    fn write(schema: Vec<ColumnSchema>) -> Rows {
        let values = vec![Value::default(); schema.len()];
        Rows {
            schema,
            rows: vec![Row { values }],
        }
    }

    fn rejected(rows: &Rows, can_alter: bool, expected: &str) {
        let err = validate_rows_for_existing_table(rows, &table(), can_alter).unwrap_err();
        assert!(err.to_string().contains(expected), "{err}");
    }

    #[test]
    fn rejected_pipeline_schema() {
        let mut rows = write(vec![
            timestamp("t"),
            tag_column_schema("newtag", ColumnDataType::String),
            field_column_schema("newfield", ColumnDataType::Int64),
        ]);
        rows.rows[0].values = vec![
            ValueData::TimestampNanosecondValue(1).into(),
            ValueData::StringValue("east".into()).into(),
            ValueData::I64Value(42).into(),
        ];
        rejected(&rows, true, "Datatype differs for column 't'");
        rows.schema[0] = tag_column_schema("t", ColumnDataType::String);
        rejected(&rows, true, "Semantic type differs for column 't'");
        rows.schema[0] = field_column_schema("t", ColumnDataType::String);
        rows.rows[0].values[0] = ValueData::StringValue("ok".into()).into();
        rejected(&rows, true, "Missing required column 'greptime_timestamp'");
        rejected(&rows, false, "Unknown column 'newtag'");
        rows.schema[0] = timestamp("second_ts");
        rejected(&rows, true, "New column 'second_ts'");
    }

    #[test]
    fn row_shape_and_values() {
        let ts = timestamp("greptime_timestamp");
        let mut rows = write(vec![ts.clone(), ts]);
        rejected(&rows, true, "Duplicate column");
        rows.schema.pop();
        rejected(&rows, true, "Expected 1 values");
        rows.rows[0].values.pop();
        rejected(&rows, true, "Null supplied for non-nullable column");
        rows.rows[0].values[0] = ValueData::I64Value(1).into();
        rejected(&rows, true, "Value datatype differs");
    }

    #[test]
    fn allowed_additions_and_omissions() {
        let mut info = table();
        let new = field_column_schema("newfield", ColumnDataType::Int64);
        let mut rows = write(vec![timestamp("greptime_timestamp"), new.clone()]);
        rows.rows[0].values[0] = ValueData::TimestampNanosecondValue(1).into();
        validate_rows_for_existing_table(&rows, &info, true).unwrap();

        let mut rows = write(vec![new]);
        info.meta.options.ttl = Some(TimeToLive::Instant);
        validate_rows_for_existing_table(&rows, &info, true).unwrap();
        rows.rows.clear();
        validate_rows_for_existing_table(&rows, &table(), true).unwrap();
    }

    #[test]
    fn logical_metric_tags_before_and_after_create() {
        let mut info = table();
        let ts = info.meta.schema.column_schemas()[0].clone();
        let host = TableColumn::new("host", ConcreteDataType::string_datatype(), false);
        info.meta.schema = Arc::new(Schema::new(vec![ts, host]));
        info.meta.primary_key_indices = vec![1];
        let options = &mut info.meta.options.extra_options;
        options.insert(LOGICAL_TABLE_METADATA_KEY.into(), "physical".into());
        let tag = |name| tag_column_schema(name, ColumnDataType::String);
        let mut rows = write(vec![timestamp("greptime_timestamp"), tag("zone")]);
        rows.rows[0].values[0] = ValueData::TimestampNanosecondValue(1).into();
        validate_rows_for_existing_table(&rows, &info, true).unwrap();
        rows.schema.push(tag("host"));
        rows.rows[0].values.push(Value::default());
        validate_rows_for_existing_table(&rows, &info, true).unwrap();

        let columns = info.meta.schema.column_schemas();
        let expr = CreateTableExpr {
            table_options: info.meta.options.extra_options.clone(),
            time_index: columns[0].name.clone(),
            column_defs: vec![
                try_as_column_def(&columns[0], false).unwrap(),
                try_as_column_def(&columns[1], true).unwrap(),
            ],
            ..Default::default()
        };
        let mut extras = HashMap::default();
        let mut validate = |rows: &Rows| {
            validate_rows_for_pending_create(rows, &expr, &mut extras, true, true, true, false)
        };
        validate(&rows).unwrap();
        rows.rows[0].values[0] = Value::default();
        let err = validate(&rows).unwrap_err();
        assert!(err.to_string().contains("Null supplied"), "{err}");
    }

    #[test]
    fn pending_create_single_value_sample_kind() {
        let float = field_column_schema("value", ColumnDataType::Float64);
        let histogram = common_query::native_histogram::native_histogram_column_schema().unwrap();
        for (field, schema) in [
            (&float, vec![histogram.clone()]),
            (&histogram, vec![float.clone()]),
            (&histogram, vec![]),
            (&histogram, vec![histogram.clone(), float.clone()]),
        ] {
            let mut expr = CreateTableExpr {
                table_name: "cpu".into(),
                column_defs: vec![ColumnDef {
                    name: field.column_name.clone(),
                    data_type: field.datatype,
                    datatype_extension: field.datatype_extension.clone(),
                    semantic_type: field.semantic_type,
                    is_nullable: true,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let mut rows = Rows {
                schema,
                rows: vec![],
            };
            for instant in [false, true] {
                if instant {
                    expr.table_options.insert(TTL_KEY.into(), "instant".into());
                    rows.rows.push(Row {
                        values: vec![Value::default(); rows.schema.len()],
                    });
                }
                for check_names in [false, true] {
                    let err = validate_rows_for_pending_create(
                        &rows,
                        &expr,
                        &mut HashMap::default(),
                        true,
                        false,
                        check_names,
                        true,
                    )
                    .unwrap_err();
                    assert!(
                        err.to_string().contains(
                            "Table `cpu` cannot mix native histogram and float sample fields"
                        ),
                        "{err}"
                    );
                }
            }
        }
    }

    #[test]
    fn pending_create_column_definitions() {
        let mut rows = write(vec![field_column_schema("status", ColumnDataType::Int64)]);
        rows.rows.clear();
        let mut expr = CreateTableExpr {
            table_name: "logs".into(),
            column_defs: vec![ColumnDef {
                name: "status".into(),
                data_type: ColumnDataType::Int64 as i32,
                semantic_type: 99,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut extras = HashMap::default();
        rows.schema[0].semantic_type = 99;
        let err =
            validate_rows_for_pending_create(&rows, &expr, &mut extras, true, false, true, false)
                .unwrap_err();
        assert!(err.to_string().contains("Invalid semantic type"), "{err}");

        expr.column_defs.clear();
        rows.schema[0].semantic_type = SemanticType::Field as i32;
        let mut validate = |rows: &Rows| {
            validate_rows_for_pending_create(rows, &expr, &mut extras, true, false, true, false)
        };
        validate(&rows).unwrap();
        validate(&rows).unwrap();
        rows.schema[0].datatype = ColumnDataType::String as i32;
        let err = validate(&rows).unwrap_err();
        assert!(
            err.to_string()
                .contains("Conflicting definitions for column 'status' in table 'logs'"),
            "{err}"
        );
    }

    #[test]
    fn conflicting_additions() {
        use ColumnDataType::{Binary, Int64, Json, String};
        use SemanticType::{Field, Tag};

        let json_binary = ColumnDataTypeExtension {
            type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary.into())),
        };
        let alter = |datatype: ColumnDataType, semantic: SemanticType| AlterTableExpr {
            table_name: "bug_t".into(),
            kind: Some(Kind::AddColumns(AddColumns {
                add_columns: vec![AddColumn {
                    column_def: Some(ColumnDef {
                        name: "newtag".into(),
                        data_type: datatype as i32,
                        datatype_extension: matches!(datatype, Json | Binary)
                            .then(|| json_binary.clone()),
                        semantic_type: semantic as i32,
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
            })),
            ..Default::default()
        };
        let json = alter(Json, Field);
        let binary = alter(Binary, Field);
        let mut pending = vec![json.clone()];
        merge_alter_table_expr(&mut pending, binary).unwrap();
        assert_eq!(pending, [json]);

        let mut pending = vec![];
        let tag = alter(String, Tag);
        merge_alter_table_expr(&mut pending, tag.clone()).unwrap();
        merge_alter_table_expr(&mut pending, tag.clone()).unwrap();
        assert_eq!(pending, [tag]);
        for conflict in [alter(Int64, Tag), alter(String, Field)] {
            let err = merge_alter_table_expr(&mut pending, conflict).unwrap_err();
            assert!(err.to_string().contains("Conflicting definitions"));
        }
    }
}
