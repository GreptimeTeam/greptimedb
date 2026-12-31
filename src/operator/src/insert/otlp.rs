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

//! Side-effect-free destination validation for prepared OTLP batches. Catalog
//! failures propagate; row errors let the converter reject complete source-point fan-outs.

use std::collections::HashSet;

use ahash::{HashMap as AHashMap, HashMapExt};
use api::helper::{ColumnDataTypeWrapper, to_grpc_value};
use api::v1::alter_table_expr::Kind;
use api::v1::column_def::try_as_column_schema;
use api::v1::{
    ColumnDataType, ColumnDef, ColumnSchema, Row, RowInsertRequest, Rows, SemanticType, Value,
};
use common_query::native_histogram::native_histogram_value_type;
use common_query::prelude::{greptime_native_histogram, greptime_timestamp, greptime_value};
use common_time::timestamp::TimeUnit;
use datatypes::schema::ColumnSchema as DataColumn;
use session::context::QueryContextRef;
use snafu::prelude::*;
use store_api::metric_engine_consts::{
    LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY,
};
use table::TableRef;

use crate::error::{self, InvalidInsertRequestSnafu, Result};
use crate::insert::{
    self, AutoCreateTableType, Inserter, MetricPhysicalSchemaKind, MetricSampleKind,
    PhysicalCreateTarget,
};
use crate::req_convert::insert::{ImpureDefaultFiller, value_matches_type};

pub struct MetricInsertPreflight {
    /// Destination and backing table observations for this request only.
    pub tables: insert::MetricTables,
    /// Rejections in batch order, then row order.
    pub rejections: Vec<Vec<Option<String>>>,
    /// Backing tables for existing or newly created logical metric-engine destinations.
    pub physical_tables: std::collections::HashMap<String, String>,
}

struct PhysicalColumns {
    narthex: bool,
    by_name: AHashMap<String, (DataColumn, SemanticType)>,
    fields: Vec<String>,
}

impl PhysicalColumns {
    fn new(columns: Vec<(DataColumn, SemanticType)>) -> Self {
        let fields = columns
            .iter()
            .filter(|(_, semantic)| *semantic == SemanticType::Field)
            .map(|(column, _)| column.name.clone())
            .collect();
        let by_name = columns
            .into_iter()
            .map(|(column, semantic)| (column.name.clone(), (column, semantic)))
            .collect();
        Self {
            by_name,
            fields,
            narthex: false,
        }
    }
}

impl Inserter {
    /// Validates and normalizes each [RowInsertRequest] row independently while sharing
    /// schema planning within each batch and rejecting surviving mixed float/histogram
    /// physical-backing conflicts across batches in [MetricInsertPreflight]. Remaining
    /// cross-point schema conflicts are resolved by the converter after this pass.
    pub async fn validate_and_normalize_otlp_metrics(
        &self,
        batches: &mut [RowInsertRequest],
        ctx: &QueryContextRef,
        metric_engine: bool,
        physical_table: &str,
    ) -> Result<MetricInsertPreflight> {
        let disabled = self.auto_create_disabled_reason(ctx)?;
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();
        let mut tables = self
            .lookup_metric_tables(insert::metric_table_names(catalog, &schema, batches.iter()))
            .await?;
        let requested = insert::narthex_requested(ctx);
        let mut float_target = None;
        let mut histogram_target = None;
        let mut common_physical_checks = AHashMap::new();
        let mut companion_physical_checks = AHashMap::new();
        let mut physical_tables = std::collections::HashMap::new();
        let mut backings = Vec::with_capacity(batches.len());
        let mut physical_columns = AHashMap::new();
        for request in batches.iter() {
            let mut kind = MetricPhysicalSchemaKind::ParquetBoth;
            let mut unit = self.auto_create_physical_table_timestamp_unit;
            let mut companion = false;
            let backing = match tables[&request.table_name].as_ref() {
                Some(table) if table.table_info().meta.engine == METRIC_ENGINE_NAME => table
                    .table_info()
                    .meta
                    .options
                    .extra_options
                    .get(LOGICAL_TABLE_METADATA_KEY)
                    .filter(|phy| !phy.is_empty())
                    .cloned(),
                None if metric_engine => {
                    if !tables.contains_key(physical_table) {
                        tables.insert(
                            physical_table.to_string(),
                            self.get_table(catalog, &schema, physical_table).await?,
                        );
                    }
                    let resolution = request
                        .rows
                        .as_ref()
                        .context(InvalidInsertRequestSnafu {
                            reason: "missing metric rows",
                        })
                        .and_then(|rows| insert::classify_metric_sample_kind(&rows.schema))
                        .and_then(|sample| {
                            let slot: &mut Option<CachedResult<PhysicalCreateTarget>> = match sample
                            {
                                MetricSampleKind::Float => &mut float_target,
                                MetricSampleKind::NativeHistogram => &mut histogram_target,
                            };
                            let target = match slot {
                                Some(target) => target,
                                None => slot.insert(extract_cacheable_result(
                                    insert::resolve_metric_physical_target(
                                        physical_table,
                                        tables[physical_table].as_ref(),
                                        requested,
                                        sample,
                                    ),
                                )?),
                            };
                            target.as_ref().map_err(|reason| invalid(reason.clone()))
                        });
                    let target = match resolution {
                        Ok(target) => target,
                        Err(err) => {
                            backings.push(Err(err));
                            continue;
                        }
                    };
                    kind = target.kind;
                    unit = target.time_index_unit.unwrap_or(unit);
                    companion = target.physical_table != physical_table;
                    Some(target.physical_table.clone())
                }
                _ => None,
            };
            if let Some(name) = &backing {
                if !tables.contains_key(name) {
                    tables.insert(name.clone(), self.get_table(catalog, &schema, name).await?);
                }
                let physical = tables[name].as_ref();
                unit = physical
                    .and_then(insert::table_time_index_unit)
                    .unwrap_or(unit);
                physical_columns.entry(name.clone()).or_insert_with(|| {
                    let mut columns = PhysicalColumns::new(
                        physical
                            .map(table_columns)
                            .unwrap_or_else(|| default_physical_columns_for_kind(unit, kind)),
                    );
                    columns.narthex = physical
                        .map_or(kind != MetricPhysicalSchemaKind::ParquetBoth, |table| {
                            table.table_info().meta.options.is_narthex_physical_table()
                        });
                    columns
                });
            }
            backings.push(Ok((backing, unit, companion)));
        }
        // Match ordinary insertion: impure defaults are evaluated once per table
        // and request, while supplied nulls remain supplied nulls.
        let mut fillers = AHashMap::new();
        type Resolution = Result<(Option<String>, TimeUnit, bool)>;
        let mut build_plan = |source: &mut RowInsertRequest, resolution: Resolution| {
            let (resolved, unit, companion) = resolution?;
            let backing = resolved.as_ref();
            let rows = source.rows.as_mut().context(InvalidInsertRequestSnafu {
                reason: "missing metric rows",
            })?;
            let input_columns = rows.schema.len();
            let source_timestamp = timestamp_column(&rows.schema);
            let mut planning_rows = Rows {
                schema: std::mem::take(&mut rows.schema),
                rows: Vec::new(),
            };
            let auto_create = disabled.is_none()
                || Self::is_auto_create_exempt_private_table(
                    &ctx.current_schema(),
                    &source.table_name,
                );
            let target = tables[&source.table_name].as_ref();
            if let Some(name) = backing {
                insert::ensure_logical_destination(name != &source.table_name)?;
            }
            let physical = backing.and_then(|name| tables[name].as_ref());
            if let (Some(name), Some(physical)) = (backing, physical) {
                // An existing logical table can use a float backing named like a companion.
                if companion {
                    cached_check(&mut companion_physical_checks, name, || {
                        insert::validate_narthex_histogram_physical_table(&physical.table_info())
                    })?;
                }
                cached_check(&mut common_physical_checks, name, || {
                    let info = physical.table_info();
                    if requested {
                        insert::ensure_narthex_physical_table(&info)?;
                    }
                    ensure!(
                        info.meta
                            .options
                            .extra_options
                            .contains_key(PHYSICAL_TABLE_METADATA_KEY),
                        InvalidInsertRequestSnafu {
                            reason: "selected backing table is not a physical metric table"
                        }
                    );
                    Ok(())
                })?;
            }
            if metric_engine {
                ensure!(
                    backing.is_none() || physical.is_some() || auto_create,
                    InvalidInsertRequestSnafu {
                        reason: format!(
                            "missing physical table and {}",
                            disabled.unwrap_or_default()
                        ),
                    }
                );
                let unit = target
                    .and_then(insert::table_time_index_unit)
                    .unwrap_or(unit);
                insert::convert_rows_time_unit(&mut planning_rows, unit)?;
            }
            let mut columns = if let Some(table) = target {
                ensure!(
                    !table
                        .table_info()
                        .meta
                        .options
                        .extra_options
                        .contains_key(PHYSICAL_TABLE_METADATA_KEY),
                    InvalidInsertRequestSnafu {
                        reason: "direct writes to a physical metric table are forbidden",
                    }
                );
                // Ordinary OTLP insertion does not rename columns.
                insert::accommodate_existing_table_schema(
                    &mut planning_rows.schema,
                    table,
                    metric_engine,
                    true,
                )?;
                let mut columns = table_columns(table);
                if auto_create
                    && let Some(alter) = self.get_alter_table_expr_on_demand(
                        &planning_rows.schema,
                        table,
                        ctx,
                        true,
                    )?
                    && let Some(Kind::AddColumns(add)) = alter.kind
                {
                    for column in add.add_columns {
                        let def = column
                            .column_def
                            .with_context(|| InvalidInsertRequestSnafu {
                                reason: "missing column definition",
                            })?;
                        columns.push(column_definition(&def)?);
                    }
                }
                columns
            } else {
                ensure!(
                    auto_create,
                    InvalidInsertRequestSnafu {
                        reason: format!(
                            "missing table `{}` and {}",
                            source.table_name,
                            disabled.unwrap_or_default()
                        ),
                    }
                );
                let create_type = if metric_engine {
                    AutoCreateTableType::Logical(
                        backing
                            .context(InvalidInsertRequestSnafu {
                                reason: "missing metric backing",
                            })?
                            .clone(),
                    )
                } else {
                    AutoCreateTableType::Physical
                };
                let create = self.get_create_table_expr_on_demand(
                    &source.table_name,
                    &planning_rows.schema,
                    &create_type,
                    ctx,
                    None,
                )?;
                if metric_engine {
                    ensure!(
                        create
                            .column_defs
                            .iter()
                            .filter(|c| c.semantic_type == SemanticType::Field as i32)
                            .count()
                            == 1,
                        InvalidInsertRequestSnafu {
                            reason: "logical metrics require exactly one sample field"
                        }
                    );
                }
                create
                    .column_defs
                    .iter()
                    .map(column_definition)
                    .collect::<Result<Vec<_>>>()?
            };
            if let Some(backing) = backing {
                // Logical tag nullability follows the shared physical schema.
                for (column, semantic) in &mut columns {
                    if *semantic == SemanticType::Tag {
                        column.set_nullable();
                    }
                }
                validate_physical_columns(
                    &planning_rows,
                    &physical_columns[backing.as_str()],
                    auto_create,
                )?;
            }
            // Only defaults need values in the planning template.
            planning_rows.rows.push(Row::default());
            if let Some(table) = target {
                if !fillers.contains_key(&source.table_name) {
                    fillers.insert(
                        source.table_name.clone(),
                        ImpureDefaultFiller::new(table.table_info())?,
                    );
                }
                fillers[&source.table_name].fill_rows(&mut planning_rows);
            }
            let plan =
                RowValidationPlan::new(input_columns, source_timestamp, planning_rows, &columns)?;
            Ok((plan, resolved))
        };
        let mut conflicts = HashSet::new();
        let mut rejections = Vec::with_capacity(batches.len());
        for (request, resolution) in batches.iter_mut().zip(backings) {
            let num_rows = request
                .rows
                .as_ref()
                .context(InvalidInsertRequestSnafu {
                    reason: "missing metric rows",
                })?
                .rows
                .len();
            let (plan, backing) = match build_plan(request, resolution) {
                Ok(plan) => plan,
                Err(err) if attributable(&err) => {
                    rejections.push(vec![Some(err.to_string()); num_rows]);
                    continue;
                }
                Err(err) => return Err(err),
            };
            let rows = request.rows.as_mut().context(InvalidInsertRequestSnafu {
                reason: "missing metric rows",
            })?;
            let mut errors = Vec::with_capacity(num_rows);
            for row in &mut rows.rows {
                match plan.apply_row(row) {
                    Ok(()) => errors.push(None),
                    Err(err) if attributable(&err) => errors.push(Some(err.to_string())),
                    Err(err) => return Err(err),
                }
            }
            if errors.iter().any(Option::is_none)
                && let Some(backing) = backing
            {
                let name = &request.table_name;
                let previous = physical_tables
                    .entry(name.clone())
                    .or_insert_with(|| backing.clone());
                if *previous != backing {
                    conflicts.insert(name.clone());
                }
            }
            rows.schema = plan.schema;
            rejections.push(errors);
        }
        if !conflicts.is_empty() {
            for (request, errors) in batches.iter().zip(&mut rejections) {
                let name = &request.table_name;
                if conflicts.contains(name) && errors.iter().any(Option::is_none) {
                    physical_tables.remove(name);
                    errors.fill(Some(format!(
                        "Table `{name}` cannot mix native histogram and float sample fields"
                    )));
                }
            }
        }
        Ok(MetricInsertPreflight {
            tables: insert::MetricTables::new(catalog, schema, tables),
            rejections,
            physical_tables,
        })
    }
}

type CachedResult<T> = std::result::Result<T, String>;

fn extract_cacheable_result<T>(result: Result<T>) -> Result<CachedResult<T>> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(error::Error::InvalidInsertRequest { reason, .. }) => Ok(Err(reason)),
        Err(err) => Err(err),
    }
}

fn cached_check(
    checks: &mut AHashMap<String, CachedResult<()>>,
    name: &str,
    check: impl FnOnce() -> Result<()>,
) -> Result<()> {
    if let Some(result) = checks.get(name) {
        return result.clone().map_err(invalid);
    }
    let result = extract_cacheable_result(check())?;
    checks.insert(name.to_string(), result.clone());
    result.map_err(invalid)
}

fn attributable(err: &error::Error) -> bool {
    matches!(
        err,
        error::Error::InvalidInsertRequest { .. }
            | error::Error::BuildCreateExprOnInsertion { .. }
            | error::Error::FindNewColumnsOnInsertion { .. }
            | error::Error::InvalidColumnDef { .. }
    )
}

fn invalid(reason: impl Into<String>) -> error::Error {
    InvalidInsertRequestSnafu {
        reason: reason.into(),
    }
    .build()
}

fn column_definition(def: &ColumnDef) -> Result<(DataColumn, SemanticType)> {
    let column = try_as_column_schema(def).map_err(|err| invalid(err.to_string()))?;
    let semantic =
        SemanticType::try_from(def.semantic_type).map_err(|err| invalid(err.to_string()))?;
    Ok((column, semantic))
}

fn table_columns(table: &TableRef) -> Vec<(DataColumn, SemanticType)> {
    let info = table.table_info();
    let primary_keys: HashSet<_> = info.meta.primary_key_indices.iter().copied().collect();
    info.meta
        .schema
        .column_schemas()
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let semantic = if column.is_time_index() {
                SemanticType::Timestamp
            } else if primary_keys.contains(&index) {
                SemanticType::Tag
            } else {
                SemanticType::Field
            };
            (column.clone(), semantic)
        })
        .collect()
}

#[cfg(test)]
fn default_physical_columns(unit: TimeUnit) -> Vec<(DataColumn, SemanticType)> {
    default_physical_columns_for_kind(unit, MetricPhysicalSchemaKind::ParquetBoth)
}

fn default_physical_columns_for_kind(
    unit: TimeUnit,
    kind: MetricPhysicalSchemaKind,
) -> Vec<(DataColumn, SemanticType)> {
    use datatypes::prelude::ConcreteDataType;
    let mut columns = vec![(
        DataColumn::new(
            greptime_timestamp(),
            ConcreteDataType::timestamp_datatype(unit),
            false,
        )
        .with_time_index(true),
        SemanticType::Timestamp,
    )];
    if kind != MetricPhysicalSchemaKind::NarthexHistogram {
        columns.push((
            DataColumn::new(greptime_value(), ConcreteDataType::float64_datatype(), true),
            SemanticType::Field,
        ));
    }
    if kind != MetricPhysicalSchemaKind::NarthexFloat {
        columns.push((
            DataColumn::new(
                greptime_native_histogram(),
                native_histogram_value_type().clone(),
                true,
            ),
            SemanticType::Field,
        ));
    }
    columns
}

fn check_definition(
    source: &ColumnSchema,
    target: &DataColumn,
    semantic: SemanticType,
) -> Result<()> {
    ensure!(
        api::helper::is_column_type_value_eq(
            source.datatype,
            source.datatype_extension.clone(),
            &target.data_type
        ) && source.semantic_type == semantic as i32,
        InvalidInsertRequestSnafu {
            reason: format!(
                "incompatible datatype or semantic type for column `{}`",
                source.column_name
            ),
        }
    );
    Ok(())
}

fn validate_physical_columns(
    rows: &Rows,
    columns: &PhysicalColumns,
    auto_create: bool,
) -> Result<()> {
    for source in &rows.schema {
        if let Some((target, semantic)) = columns.by_name.get(&source.column_name) {
            check_definition(source, target, *semantic)?;
        } else {
            ensure!(
                auto_create,
                InvalidInsertRequestSnafu {
                    reason: format!(
                        "missing physical column `{}` while auto-DDL is disabled",
                        source.column_name
                    )
                }
            );
            ensure!(
                source.semantic_type == SemanticType::Tag as i32
                    || (!columns.narthex
                        && source.semantic_type == SemanticType::Field as i32
                        && api::helper::is_column_type_value_eq(
                            source.datatype,
                            source.datatype_extension.clone(),
                            native_histogram_value_type()
                        )),
                InvalidInsertRequestSnafu {
                    reason: format!("cannot add physical column `{}`", source.column_name)
                }
            );
        }
    }
    for name in &columns.fields {
        if !rows.schema.iter().any(|c| c.column_name == *name) {
            let (column, _) = &columns.by_name[name];
            ensure!(
                !column.is_default_impure(),
                InvalidInsertRequestSnafu {
                    reason: format!("impure default for physical field `{}`", column.name)
                }
            );
            ensure!(
                column
                    .create_default()
                    .map_err(|e| invalid(e.to_string()))?
                    .is_some(),
                InvalidInsertRequestSnafu {
                    reason: format!("missing required physical field `{}`", column.name)
                }
            );
        }
    }
    Ok(())
}

/// Schema decisions are shared; row values are always checked independently.
struct RowValidationPlan {
    input_columns: usize,
    schema: Vec<ColumnSchema>,
    nullable: Vec<bool>,
    defaults: Vec<Value>,
    timestamp: Option<(usize, TimeUnit, TimeUnit)>,
}

impl RowValidationPlan {
    fn new(
        input_columns: usize,
        source_timestamp: Option<(usize, TimeUnit)>,
        mut template: Rows,
        columns: &[(DataColumn, SemanticType)],
    ) -> Result<Self> {
        let by_name: AHashMap<_, _> = columns
            .iter()
            .map(|(column, semantic)| (column.name.as_str(), (column, *semantic)))
            .collect();
        let mut names = HashSet::new();
        let mut nullable = Vec::with_capacity(columns.len());
        for source in &template.schema {
            ensure!(
                names.insert(source.column_name.as_str()),
                InvalidInsertRequestSnafu {
                    reason: format!("duplicate column `{}`", source.column_name),
                }
            );
            let (target, semantic) = by_name
                .get(source.column_name.as_str())
                .ok_or_else(|| invalid(format!("unknown column `{}`", source.column_name)))?;
            check_definition(source, target, *semantic)?;
            nullable.push(target.is_nullable());
        }
        let missing = columns
            .iter()
            .filter(|(column, _)| !names.contains(column.name.as_str()))
            .collect::<Vec<_>>();
        let mut row = template.rows.pop().context(InvalidInsertRequestSnafu {
            reason: "missing normalization template",
        })?;
        // Resolve omissions before schemas are merged; an explicit null never uses a default.
        for (column, semantic) in missing {
            let value = column
                .create_default()
                .map_err(|err| invalid(err.to_string()))?
                .ok_or_else(|| invalid(format!("missing required column `{}`", column.name)))?;
            let (datatype, datatype_extension) =
                ColumnDataTypeWrapper::try_from(column.data_type.clone())
                    .map_err(|err| invalid(err.to_string()))?
                    .into_parts();
            template.schema.push(ColumnSchema {
                column_name: column.name.clone(),
                datatype: datatype as i32,
                semantic_type: *semantic as i32,
                datatype_extension,
                options: None,
            });
            row.values.push(to_grpc_value(value));
            nullable.push(column.is_nullable());
        }
        ensure!(
            row.values.len() + input_columns == template.schema.len(),
            InvalidInsertRequestSnafu {
                reason: "invalid normalization template"
            }
        );
        let defaults = row.values;
        for ((source, nullable), value) in template.schema[input_columns..]
            .iter()
            .zip(&nullable[input_columns..])
            .zip(&defaults)
        {
            validate_value(value, source, *nullable)?;
        }
        let timestamp = source_timestamp.and_then(|(index, source)| {
            let target = ColumnDataType::try_from(template.schema[index].datatype)
                .ok()
                .and_then(api::helper::timestamp_unit)?;
            (source != target).then_some((index, source, target))
        });
        Ok(Self {
            input_columns,
            schema: template.schema,
            nullable,
            defaults,
            timestamp,
        })
    }

    fn apply_row(&self, row: &mut Row) -> Result<()> {
        ensure!(
            row.values.len() == self.input_columns,
            InvalidInsertRequestSnafu {
                reason: "column count mismatch",
            }
        );
        if let Some((index, source, target)) = self.timestamp
            && let Some(value) = row.values[index].value_data.take()
        {
            row.values[index].value_data =
                insert::convert_timestamp_value_data(value, source, target, index)?;
        }
        for ((source, nullable), value) in self.schema.iter().zip(&self.nullable).zip(&row.values) {
            validate_value(value, source, *nullable)?;
        }
        row.values.extend_from_slice(&self.defaults);
        Ok(())
    }
}

fn timestamp_column(schema: &[ColumnSchema]) -> Option<(usize, TimeUnit)> {
    let index = schema
        .iter()
        .position(|column| column.semantic_type == SemanticType::Timestamp as i32)?;
    let unit = ColumnDataType::try_from(schema[index].datatype)
        .ok()
        .and_then(api::helper::timestamp_unit)?;
    Some((index, unit))
}

fn validate_value(value: &Value, source: &ColumnSchema, nullable: bool) -> Result<()> {
    ensure!(
        value_matches_type(value, source.datatype, source.datatype_extension.as_ref()),
        InvalidInsertRequestSnafu {
            reason: format!("value datatype differs for `{}`", source.column_name)
        }
    );
    ensure!(
        value.value_data.is_some() || nullable,
        InvalidInsertRequestSnafu {
            reason: format!(
                "null supplied for non-nullable column `{}`",
                source.column_name
            ),
        }
    );
    Ok(())
}

#[cfg(test)]
fn validate_and_fill_rows(rows: &mut Rows, columns: &[(DataColumn, SemanticType)]) -> Result<()> {
    let template = Rows {
        schema: rows.schema.clone(),
        rows: vec![Row::default()],
    };
    let plan = RowValidationPlan::new(
        rows.schema.len(),
        timestamp_column(&rows.schema),
        template,
        columns,
    )?;
    for row in &mut rows.rows {
        plan.apply_row(row)?;
    }
    rows.schema = plan.schema;
    Ok(())
}

#[cfg(test)]
mod tests {
    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, Row};
    use common_catalog::consts::metrics_native_histogram_table_name;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnDefaultConstraint;
    use datatypes::value::Value as DataValue;

    use super::*;

    use crate::insert::tests::{
        default_ctx, logical_float, make_ddl_test_harness, metric_physical, prom_float_request,
        prom_histogram_request,
    };

    #[tokio::test]
    async fn repeated_target_failures_preserve_the_original_reason() {
        let histogram = metric_physical("phy", "narthex", true);
        let float = metric_physical("phy", "narthex", false);
        let companion = metrics_native_histogram_table_name("phy");
        let collision = metric_physical(&companion, "narthex", false);
        for (tables, mut batches, reason) in [
            (
                vec![&histogram],
                [
                    prom_float_request("cpu", &[]),
                    prom_float_request("ram", &[]),
                ],
                "Physical table `phy` stores native histograms and cannot host float logical tables; target a float physical table instead",
            ),
            (
                vec![&float, &collision],
                [
                    prom_histogram_request("latency"),
                    prom_histogram_request("size"),
                ],
                format!("Physical table `{companion}` has no native histogram field; select another table with an explicit physical_table override").as_str(),
            ),
        ] {
            let (inserter, _, _, _, _) = make_ddl_test_harness(&tables, true).await;
            let plan = inserter
                .validate_and_normalize_otlp_metrics(&mut batches, &default_ctx(), true, "phy")
                .await
                .unwrap();
            assert_eq!(
                plan.rejections,
                vec![vec![Some(invalid(reason).to_string())]; 2]
            );
            assert!(plan.physical_tables.is_empty());
        }
    }

    #[tokio::test]
    async fn companion_checks_are_independent_of_existing_float_backings() {
        let base = metric_physical("phy", "narthex", false);
        let companion = metrics_native_histogram_table_name("phy");
        let backing = metric_physical(&companion, "narthex", false);
        let cpu = logical_float(51, "cpu", &companion);
        let (inserter, _, _, _, _) = make_ddl_test_harness(&[&base, &backing, &cpu], true).await;
        for float_index in [0, 1] {
            let mut batches = [
                prom_float_request("cpu", &[]),
                prom_histogram_request("latency"),
            ];
            batches.swap(0, float_index);
            let plan = inserter
                .validate_and_normalize_otlp_metrics(&mut batches, &default_ctx(), true, "phy")
                .await
                .unwrap();
            assert_eq!(plan.rejections[float_index], [None]);
            assert!(
                plan.rejections[1 - float_index][0]
                    .as_ref()
                    .unwrap()
                    .contains("has no native histogram field")
            );
            assert_eq!(plan.physical_tables["cpu"], companion);
            assert!(!plan.physical_tables.contains_key("latency"));
        }
    }

    #[tokio::test]
    async fn empty_physical_table_rejects_new_targets_but_keeps_existing_logical() {
        let base = metric_physical("phy", "narthex", false);
        let cpu = logical_float(51, "cpu", "phy");
        let (inserter, _, _, _, _) = make_ddl_test_harness(&[&base, &cpu], true).await;

        let mut existing = [prom_float_request("cpu", &[])];
        let plan = inserter
            .validate_and_normalize_otlp_metrics(&mut existing, &default_ctx(), true, "")
            .await
            .unwrap();
        assert_eq!(plan.rejections, vec![vec![None]]);
        assert_eq!(plan.physical_tables["cpu"], "phy");

        for requested in [false, true] {
            let ctx = if requested {
                let mut ctx = default_ctx().fork();
                ctx.set_extension(session::hints::EXPERIMENTAL_NARTHEX_EXTENSION_KEY, "true");
                std::sync::Arc::new(ctx)
            } else {
                default_ctx()
            };
            for mut batches in [
                [prom_float_request("new_cpu", &[])],
                [prom_histogram_request("new_hist")],
            ] {
                let err = inserter
                    .validate_and_normalize_otlp_metrics(&mut batches, &ctx, true, "")
                    .await
                    .err()
                    .unwrap();
                assert!(
                    matches!(err, error::Error::InvalidTableName { ref table_name, .. } if table_name.is_empty()),
                    "requested={requested}, err={err}"
                );
            }
        }
    }

    #[tokio::test]
    async fn only_surviving_batches_determine_the_backing() {
        let base = metric_physical("phy", "narthex", false);
        let (inserter, _, _, _, _) = make_ddl_test_harness(&[&base], true).await;
        for invalid in [true, false] {
            let mut batches = [prom_float_request("m", &[]), prom_histogram_request("m")];
            if invalid {
                batches[1].rows.as_mut().unwrap().rows[0].values[1].value_data =
                    Some(ValueData::StringValue("bad".into()));
            }
            let plan = inserter
                .validate_and_normalize_otlp_metrics(&mut batches, &default_ctx(), true, "phy")
                .await
                .unwrap();
            if invalid {
                assert!(plan.rejections[0][0].is_none());
                assert!(plan.rejections[1][0].is_some());
                assert_eq!("phy", plan.physical_tables["m"]);
            } else {
                assert!(!plan.physical_tables.contains_key("m"));
                assert!(plan.rejections.iter().flatten().all(|error| {
                    error
                        .as_ref()
                        .unwrap()
                        .contains("cannot mix native histogram")
                }));
            }
        }
    }

    #[test]
    fn test_reused_plan_checks_each_value_and_timestamp() {
        let schema = vec![api::v1::helper::time_index_column_schema(
            greptime_timestamp(),
            ColumnDataType::TimestampSecond,
        )];
        let mut template = Rows {
            schema: schema.clone(),
            rows: Vec::new(),
        };
        insert::convert_rows_time_unit(&mut template, TimeUnit::Nanosecond).unwrap();
        let columns = vec![(
            DataColumn::new(
                greptime_timestamp(),
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            )
            .with_time_index(true),
            SemanticType::Timestamp,
        )];
        template.rows.push(Row::default());
        let plan =
            RowValidationPlan::new(schema.len(), timestamp_column(&schema), template, &columns)
                .unwrap();
        for (value, valid) in [
            (Some(ValueData::TimestampSecondValue(1)), true),
            (Some(ValueData::StringValue("invalid".into())), false),
            (None, false),
            (Some(ValueData::TimestampSecondValue(i64::MAX)), false),
            (Some(ValueData::TimestampSecondValue(2)), true),
        ] {
            let mut rows = Rows {
                schema: schema.clone(),
                rows: vec![Row {
                    values: vec![Value { value_data: value }],
                }],
            };
            assert_eq!(plan.apply_row(&mut rows.rows[0]).is_ok(), valid);
            if valid {
                assert_eq!(
                    plan.schema[0].datatype,
                    ColumnDataType::TimestampNanosecond as i32
                );
                assert!(matches!(
                    rows.rows[0].values[0].value_data,
                    Some(ValueData::TimestampNanosecondValue(
                        1_000_000_000 | 2_000_000_000
                    ))
                ));
            }
        }
    }

    #[test]
    fn test_preflight_omissions_defaults_and_explicit_nulls() {
        let mut columns = default_physical_columns(TimeUnit::Millisecond);
        columns.push((
            DataColumn::new("host", ConcreteDataType::string_datatype(), false)
                .with_default_constraint(Some(ColumnDefaultConstraint::Value(DataValue::String(
                    "unknown".into(),
                ))))
                .unwrap(),
            SemanticType::Tag,
        ));
        let row = || Rows {
            schema: vec![ColumnSchema {
                column_name: greptime_timestamp().into(),
                datatype: ColumnDataType::TimestampMillisecond as i32,
                semantic_type: SemanticType::Timestamp as i32,
                ..Default::default()
            }],
            rows: vec![Row {
                values: vec![Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(1)),
                }],
            }],
        };
        let mut omitted = row();
        validate_and_fill_rows(&mut omitted, &columns).unwrap();
        assert_eq!(omitted.schema[3].column_name, "host");
        assert_eq!(
            omitted.rows[0].values[3].value_data,
            Some(ValueData::StringValue("unknown".into()))
        );
        omitted.rows[0].values[3] = Value::default();
        assert!(validate_and_fill_rows(&mut omitted, &columns).is_err());
        columns[3].0 = DataColumn::new("host", ConcreteDataType::string_datatype(), false);
        assert!(validate_and_fill_rows(&mut row(), &columns).is_err());
        columns[3].0.set_nullable();
        let mut nullable = row();
        validate_and_fill_rows(&mut nullable, &columns).unwrap();
        assert_eq!(nullable.rows[0].values[3].value_data, None);
    }

    #[test]
    fn test_preflight_existing_columns_and_physical_definitions() {
        let columns = default_physical_columns(TimeUnit::Millisecond);
        let mut rows = Rows {
            schema: vec![ColumnSchema {
                column_name: greptime_timestamp().into(),
                datatype: ColumnDataType::TimestampMillisecond as i32,
                semantic_type: SemanticType::Timestamp as i32,
                ..Default::default()
            }],
            rows: vec![Row {
                values: vec![Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(1)),
                }],
            }],
        };
        validate_and_fill_rows(&mut rows, &columns).unwrap();
        for case in 0..3 {
            let mut invalid = rows.clone();
            match case {
                0 => invalid.schema[0].semantic_type = SemanticType::Tag as i32,
                1 => invalid.schema[0].datatype = ColumnDataType::TimestampNanosecond as i32,
                _ => {
                    invalid.rows[0].values[0].value_data =
                        Some(ValueData::StringValue("bad".into()))
                }
            }
            assert!(validate_and_fill_rows(&mut invalid, &columns).is_err());
        }
        let columns = PhysicalColumns::new(columns);
        rows.schema[1].column_name = "new_field".into();
        assert!(validate_physical_columns(&rows, &columns, true).is_err());
        rows.schema[1].semantic_type = SemanticType::Tag as i32;
        rows.schema[1].datatype = ColumnDataType::String as i32;
        assert!(validate_physical_columns(&rows, &columns, false).is_err());
        assert!(validate_physical_columns(&rows, &columns, true).is_ok());
    }

    #[test]
    fn narthex_cannot_add_histogram_field() {
        let rows = Rows {
            schema: vec![common_query::native_histogram::native_histogram_column_schema().unwrap()],
            rows: vec![],
        };
        let mut columns = PhysicalColumns::new(default_physical_columns_for_kind(
            TimeUnit::Microsecond,
            MetricPhysicalSchemaKind::NarthexFloat,
        ));
        validate_physical_columns(&rows, &columns, true).unwrap();
        columns.narthex = true;
        assert!(validate_physical_columns(&rows, &columns, true).is_err());
    }

    #[test]
    fn test_preflight_shared_physical_field_defaults() {
        let rows = Rows {
            schema: vec![api::v1::helper::time_index_column_schema(
                greptime_timestamp(),
                ColumnDataType::TimestampMillisecond,
            )],
            ..Default::default()
        };
        let required = DataColumn::new("required", ConcreteDataType::float64_datatype(), false);
        let defaulted = required
            .clone()
            .with_default_constraint(Some(ColumnDefaultConstraint::Value(DataValue::Float64(
                1.0.into(),
            ))))
            .unwrap();
        let impure = DataColumn::new(
            "impure",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_default_constraint(Some(ColumnDefaultConstraint::Function(
            "current_timestamp()".into(),
        )))
        .unwrap();
        for (field, error) in [
            (required, Some("missing required physical field `required`")),
            (defaulted, None),
            (impure, Some("impure default for physical field `impure`")),
        ] {
            let mut columns = default_physical_columns(TimeUnit::Millisecond);
            columns.extend((0..1024).map(|index| {
                (
                    DataColumn::new(
                        format!("unrelated_tag_{index}"),
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    SemanticType::Tag,
                )
            }));
            columns.push((field, SemanticType::Field));
            let columns = PhysicalColumns::new(columns);
            for auto_create in [false, true] {
                let result = validate_physical_columns(&rows, &columns, auto_create);
                if let Some(error) = error {
                    assert!(result.unwrap_err().to_string().contains(error));
                } else {
                    result.unwrap();
                }
            }
        }
    }
}
