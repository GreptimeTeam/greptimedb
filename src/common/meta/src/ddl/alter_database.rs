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

use async_trait::async_trait;
use common_procedure::error::{FromJsonSnafu, Result as ProcedureResult, ToJsonSnafu};
use common_procedure::{
    Context as ProcedureContext, EventContext, EventTrigger, LockKey, Procedure, Status,
};
use common_telemetry::tracing::info;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::mito_engine_options::{TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM, TWCS_TRIGGER_FILE_NUM};
use strum::AsRefStr;

use crate::cache_invalidator::Context;
use crate::ddl::DdlContext;
use crate::ddl::event::database::{ALTER_DATABASE_EVENT_TYPE, DatabaseDdlEvent};
use crate::ddl::utils::map_to_procedure_error;
use crate::error::{InvalidProtoMsgSnafu, Result, SchemaNotFoundSnafu};
use crate::instruction::CacheIdent;
use crate::key::DeserializedValueWithBytes;
use crate::key::schema_name::{
    SchemaName, SchemaNameKey, SchemaNameValue, ensure_schema_extra_options_compatible,
};
use crate::lock_key::{CatalogLock, SchemaLock};
use crate::rpc::ddl::UnsetDatabaseOption::{self};
use crate::rpc::ddl::{AlterDatabaseKind, AlterDatabaseTask, SetDatabaseOption};

pub struct AlterDatabaseProcedure {
    pub context: DdlContext,
    pub data: AlterDatabaseData,
}

fn twcs_trigger_alias(key: &str) -> Option<&'static str> {
    match key {
        TWCS_TRIGGER_FILE_NUM => Some(TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM),
        TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM => Some(TWCS_TRIGGER_FILE_NUM),
        _ => None,
    }
}

fn build_new_schema_value(
    mut value: SchemaNameValue,
    alter_kind: &AlterDatabaseKind,
) -> Result<SchemaNameValue> {
    match alter_kind {
        AlterDatabaseKind::SetDatabaseOptions(options) => {
            for option in options.0.iter() {
                match option {
                    SetDatabaseOption::Ttl(ttl) => {
                        value.ttl = Some(*ttl);
                    }
                    SetDatabaseOption::Other(key, val) => {
                        // Keep the legacy key so older versions can read it after a downgrade.
                        // Persisting both aliases would deserialize as a duplicate field.
                        let persisted_key = if twcs_trigger_alias(key).is_some() {
                            value.extra_options.remove(TWCS_TRIGGER_FILE_NUM);
                            value
                                .extra_options
                                .remove(TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM);
                            TWCS_TRIGGER_FILE_NUM
                        } else {
                            key
                        };
                        value
                            .extra_options
                            .insert(persisted_key.to_string(), val.clone());
                    }
                }
            }
        }
        AlterDatabaseKind::UnsetDatabaseOptions(keys) => {
            for key in keys.0.iter() {
                match key {
                    UnsetDatabaseOption::Ttl => value.ttl = None,
                    UnsetDatabaseOption::Other(key) => {
                        value.extra_options.remove(key);
                        if let Some(alias) = twcs_trigger_alias(key) {
                            value.extra_options.remove(alias);
                        }
                    }
                }
            }
        }
    }
    ensure_schema_extra_options_compatible(&value.extra_options)?;
    Ok(value)
}

impl AlterDatabaseProcedure {
    pub const TYPE_NAME: &'static str = "metasrv-procedure::AlterDatabase";

    pub fn new(task: AlterDatabaseTask, context: DdlContext) -> Result<Self> {
        Ok(Self {
            context,
            data: AlterDatabaseData::new(task)?,
        })
    }

    pub fn from_json(json: &str, context: DdlContext) -> ProcedureResult<Self> {
        let data = serde_json::from_str(json).context(FromJsonSnafu)?;

        Ok(Self { context, data })
    }

    pub async fn on_prepare(&mut self) -> Result<Status> {
        let value = self
            .context
            .table_metadata_manager
            .schema_manager()
            .get(SchemaNameKey::new(self.data.catalog(), self.data.schema()))
            .await?;

        ensure!(
            value.is_some(),
            SchemaNotFoundSnafu {
                table_schema: self.data.schema(),
            }
        );

        self.data.schema_value = value;
        self.data.state = AlterDatabaseState::UpdateMetadata;

        Ok(Status::executing(true))
    }

    pub async fn on_update_metadata(&mut self) -> Result<Status> {
        let schema_name = SchemaNameKey::new(self.data.catalog(), self.data.schema());

        // Safety: schema_value is not None.
        let current_schema_value = self.data.schema_value.as_ref().unwrap();

        let new_schema_value = build_new_schema_value(
            current_schema_value.get_inner_ref().clone(),
            &self.data.kind,
        )?;

        self.context
            .table_metadata_manager
            .schema_manager()
            .update(schema_name, current_schema_value, &new_schema_value)
            .await?;

        info!("Updated database metadata for schema {schema_name}");
        self.data.state = AlterDatabaseState::InvalidateSchemaCache;
        Ok(Status::executing(true))
    }

    pub async fn on_invalidate_schema_cache(&mut self) -> Result<Status> {
        let cache_invalidator = &self.context.cache_invalidator;
        cache_invalidator
            .invalidate(
                &Context::default(),
                &[CacheIdent::SchemaName(SchemaName {
                    catalog_name: self.data.catalog().to_string(),
                    schema_name: self.data.schema().to_string(),
                })],
            )
            .await?;

        Ok(Status::done())
    }
}

#[async_trait]
impl Procedure for AlterDatabaseProcedure {
    fn type_name(&self) -> &str {
        Self::TYPE_NAME
    }

    async fn execute(&mut self, _ctx: &ProcedureContext) -> ProcedureResult<Status> {
        match self.data.state {
            AlterDatabaseState::Prepare => self.on_prepare().await,
            AlterDatabaseState::UpdateMetadata => self.on_update_metadata().await,
            AlterDatabaseState::InvalidateSchemaCache => self.on_invalidate_schema_cache().await,
        }
        .map_err(map_to_procedure_error)
    }

    fn dump(&self) -> ProcedureResult<String> {
        serde_json::to_string(&self.data).context(ToJsonSnafu)
    }

    fn lock_key(&self) -> LockKey {
        let catalog = self.data.catalog();
        let schema = self.data.schema();

        let lock_key = vec![
            CatalogLock::Read(catalog).into(),
            SchemaLock::write(catalog, schema).into(),
        ];

        LockKey::new(lock_key)
    }

    fn event(&self, ctx: &EventContext<'_>) -> Option<Box<dyn common_event_recorder::Event>> {
        if !ctx.event_type_filter.allows(ALTER_DATABASE_EVENT_TYPE) {
            return None;
        }

        let event = if matches!(&ctx.trigger, EventTrigger::Submitted) {
            DatabaseDdlEvent::alter_submitted(
                self.data.catalog(),
                self.data.schema(),
                &self.data.kind,
            )
        } else {
            DatabaseDdlEvent::alter_lifecycle(self.data.catalog(), self.data.schema())
        };
        Some(Box::new(event))
    }
}

#[derive(Debug, Serialize, Deserialize, AsRefStr)]
enum AlterDatabaseState {
    Prepare,
    UpdateMetadata,
    InvalidateSchemaCache,
}

/// The data of alter database procedure.
#[derive(Debug, Serialize, Deserialize)]
pub struct AlterDatabaseData {
    state: AlterDatabaseState,
    kind: AlterDatabaseKind,
    catalog_name: String,
    schema_name: String,
    schema_value: Option<DeserializedValueWithBytes<SchemaNameValue>>,
}

impl AlterDatabaseData {
    pub fn new(task: AlterDatabaseTask) -> Result<Self> {
        Ok(Self {
            state: AlterDatabaseState::Prepare,
            kind: AlterDatabaseKind::try_from(task.alter_expr.kind.context(
                InvalidProtoMsgSnafu {
                    err_msg: "missing alter database kind",
                },
            )?)?,
            catalog_name: task.alter_expr.catalog_name,
            schema_name: task.alter_expr.schema_name,
            schema_value: None,
        })
    }

    pub fn catalog(&self) -> &str {
        &self.catalog_name
    }

    pub fn schema(&self) -> &str {
        &self.schema_name
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use store_api::mito_engine_options::{
        TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM, TWCS_TRIGGER_FILE_NUM,
    };

    use api::v1::AlterDatabaseExpr;

    use crate::ddl::alter_database::{AlterDatabaseData, build_new_schema_value};
    use crate::error::Error;
    use crate::key::schema_name::SchemaNameValue;
    use crate::rpc::ddl::{
        AlterDatabaseKind, AlterDatabaseTask, SetDatabaseOption, SetDatabaseOptions,
        UnsetDatabaseOption, UnsetDatabaseOptions,
    };

    #[test]
    fn test_alter_database_task_without_kind_is_rejected() {
        let task = AlterDatabaseTask {
            alter_expr: AlterDatabaseExpr {
                catalog_name: "greptime".to_string(),
                schema_name: "public".to_string(),
                kind: None,
            },
        };
        let err = AlterDatabaseData::new(task).unwrap_err();
        assert!(matches!(err, Error::InvalidProtoMsg { .. }), "{err:?}");
    }

    #[test]
    fn test_build_new_schema_value() {
        let set_ttl = AlterDatabaseKind::SetDatabaseOptions(SetDatabaseOptions(vec![
            SetDatabaseOption::Ttl(Duration::from_secs(10).into()),
        ]));
        let current_schema_value = SchemaNameValue::default();
        let new_schema_value =
            build_new_schema_value(current_schema_value.clone(), &set_ttl).unwrap();
        assert_eq!(new_schema_value.ttl, Some(Duration::from_secs(10).into()));

        let unset_ttl_alter_kind =
            AlterDatabaseKind::UnsetDatabaseOptions(UnsetDatabaseOptions(vec![
                UnsetDatabaseOption::Ttl,
            ]));
        let new_schema_value =
            build_new_schema_value(current_schema_value, &unset_ttl_alter_kind).unwrap();
        assert_eq!(new_schema_value.ttl, None);
    }

    #[test]
    fn test_build_new_schema_value_with_compaction_options() {
        let set_compaction = AlterDatabaseKind::SetDatabaseOptions(SetDatabaseOptions(vec![
            SetDatabaseOption::Other("compaction.type".to_string(), "twcs".to_string()),
            SetDatabaseOption::Other("compaction.twcs.time_window".to_string(), "1d".to_string()),
        ]));

        let current_schema_value = SchemaNameValue::default();
        let new_schema_value =
            build_new_schema_value(current_schema_value.clone(), &set_compaction).unwrap();

        assert_eq!(
            new_schema_value.extra_options.get("compaction.type"),
            Some(&"twcs".to_string())
        );
        assert_eq!(
            new_schema_value
                .extra_options
                .get("compaction.twcs.time_window"),
            Some(&"1d".to_string())
        );

        let unset_compaction = AlterDatabaseKind::UnsetDatabaseOptions(UnsetDatabaseOptions(vec![
            UnsetDatabaseOption::Other("compaction.type".to_string()),
        ]));

        let new_schema_value = build_new_schema_value(new_schema_value, &unset_compaction).unwrap();

        assert_eq!(new_schema_value.extra_options.get("compaction.type"), None);
        assert_eq!(
            new_schema_value
                .extra_options
                .get("compaction.twcs.time_window"),
            Some(&"1d".to_string())
        );
    }

    #[test]
    fn test_set_twcs_trigger_persists_legacy_key() {
        for key in [TWCS_TRIGGER_FILE_NUM, TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM] {
            let mut current_schema_value = SchemaNameValue::default();
            current_schema_value.extra_options.insert(
                TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM.to_string(),
                "8".to_string(),
            );
            let set = AlterDatabaseKind::SetDatabaseOptions(SetDatabaseOptions(vec![
                SetDatabaseOption::Other(key.to_string(), "16".to_string()),
            ]));

            let new_schema_value = build_new_schema_value(current_schema_value, &set).unwrap();

            assert_eq!(
                new_schema_value
                    .extra_options
                    .get(TWCS_TRIGGER_FILE_NUM)
                    .map(String::as_str),
                Some("16")
            );
            assert!(
                !new_schema_value
                    .extra_options
                    .contains_key(TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM)
            );
        }
    }

    #[test]
    fn test_unset_twcs_trigger_removes_both_aliases() {
        for key in [TWCS_TRIGGER_FILE_NUM, TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM] {
            let mut current_schema_value = SchemaNameValue::default();
            current_schema_value
                .extra_options
                .insert(TWCS_TRIGGER_FILE_NUM.to_string(), "8".to_string());
            current_schema_value.extra_options.insert(
                TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM.to_string(),
                "16".to_string(),
            );
            let unset = AlterDatabaseKind::UnsetDatabaseOptions(UnsetDatabaseOptions(vec![
                UnsetDatabaseOption::Other(key.to_string()),
            ]));

            let new_schema_value = build_new_schema_value(current_schema_value, &unset).unwrap();

            assert!(
                !new_schema_value
                    .extra_options
                    .contains_key(TWCS_TRIGGER_FILE_NUM)
            );
            assert!(
                !new_schema_value
                    .extra_options
                    .contains_key(TWCS_ACTIVE_WINDOW_TRIGGER_FILE_NUM)
            );
        }
    }

    #[test]
    fn test_alter_database_rejects_append_mode_with_merge_mode() {
        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;
        use store_api::mito_engine_options::{APPEND_MODE_KEY, MERGE_MODE_KEY};

        let mut with_merge = SchemaNameValue::default();
        with_merge
            .extra_options
            .insert(MERGE_MODE_KEY.to_string(), "last_non_null".to_string());
        let set_append = AlterDatabaseKind::SetDatabaseOptions(SetDatabaseOptions(vec![
            SetDatabaseOption::Other(APPEND_MODE_KEY.to_string(), "true".to_string()),
        ]));
        let err = build_new_schema_value(with_merge.clone(), &set_append).unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert!(matches!(
            err,
            crate::error::Error::ConflictingSchemaOptions { .. }
        ));

        let unset_merge = AlterDatabaseKind::UnsetDatabaseOptions(UnsetDatabaseOptions(vec![
            UnsetDatabaseOption::Other(MERGE_MODE_KEY.to_string()),
        ]));
        let cleared = build_new_schema_value(with_merge, &unset_merge).unwrap();
        let enabled = build_new_schema_value(cleared, &set_append).unwrap();
        assert_eq!(
            enabled
                .extra_options
                .get(APPEND_MODE_KEY)
                .map(String::as_str),
            Some("true")
        );

        let set_merge = AlterDatabaseKind::SetDatabaseOptions(SetDatabaseOptions(vec![
            SetDatabaseOption::Other(MERGE_MODE_KEY.to_string(), "last_non_null".to_string()),
        ]));
        let err = build_new_schema_value(enabled, &set_merge).unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert!(matches!(
            err,
            crate::error::Error::ConflictingSchemaOptions { .. }
        ));
    }
}
