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

use clap::{Parser, ValueEnum};
use common_config::{ConfigFile, Configurable};
use common_wal::config::kafka::{DatanodeKafkaConfig, MetasrvKafkaConfig};
use common_wal::config::object_store::ObjectStoreWalConfig;
use common_wal::config::raft_engine::RaftEngineConfig;
use datanode::config::DatanodeOptions;
use flow::FlownodeOptions;
use frontend::frontend::FrontendOptions;
use meta_srv::metasrv::MetasrvOptions;
use object_store::config::ObjectStoreConfig;
use serde_json::Value;
use snafu::{ResultExt, ensure};
use standalone::options::StandaloneOptions;

use crate::error::{IllegalConfigSnafu, LoadLayeredConfigSnafu, Result};
use crate::options::GreptimeOptions;

pub(crate) const DATANODE_ENV_PREFIX: &str = "GREPTIMEDB_DATANODE";
pub(crate) const FLOWNODE_ENV_PREFIX: &str = "GREPTIMEDB_FLOWNODE";
pub(crate) const FRONTEND_ENV_PREFIX: &str = "GREPTIMEDB_FRONTEND";
pub(crate) const METASRV_ENV_PREFIX: &str = "GREPTIMEDB_METASRV";
pub(crate) const STANDALONE_ENV_PREFIX: &str = "GREPTIMEDB_STANDALONE";

/// Validates a server TOML file without starting the server.
#[derive(Parser)]
pub struct CheckConfigCommand {
    /// Server component that will load the configuration.
    #[arg(value_enum)]
    component: Component,
    /// Path to the server TOML file.
    #[arg(short, long)]
    config_file: String,
    /// Override the component's environment variable prefix.
    #[arg(long)]
    env_prefix: Option<String>,
}

#[derive(Clone, Copy, ValueEnum)]
enum Component {
    Datanode,
    Flownode,
    Frontend,
    Metasrv,
    Standalone,
}

impl CheckConfigCommand {
    /// Checks the layered options and fails if the TOML file contains unknown server keys.
    pub fn run(&self) -> Result<()> {
        match self.component {
            Component::Datanode => self.check::<DatanodeOptions>(DATANODE_ENV_PREFIX),
            Component::Flownode => self.check::<FlownodeOptions>(FLOWNODE_ENV_PREFIX),
            Component::Frontend => self.check::<FrontendOptions>(FRONTEND_ENV_PREFIX),
            Component::Metasrv => self.check::<MetasrvOptions>(METASRV_ENV_PREFIX),
            Component::Standalone => self.check::<StandaloneOptions>(STANDALONE_ENV_PREFIX),
        }
    }

    fn check<T: ServerConfig>(&self, default_env_prefix: &str) -> Result<()> {
        let env_prefix = self.env_prefix.as_deref().unwrap_or(default_env_prefix);
        load_server_options::<T>(Some(&self.config_file), env_prefix).map(|_| ())
    }
}

/// Loads server options and rejects unrecognized TOML keys before startup.
pub(crate) fn load_server_options<T: ServerConfig>(
    config_file: Option<&str>,
    env_prefix: &str,
) -> Result<GreptimeOptions<T>> {
    let Some(path) = config_file else {
        return GreptimeOptions::<T>::load_layered_options(None, env_prefix)
            .context(LoadLayeredConfigSnafu);
    };
    let (opts, file) = GreptimeOptions::<T>::load_layered_options_with_file(path, env_prefix)
        .context(LoadLayeredConfigSnafu)?;
    reject_unknown_file_keys(&file, &opts)?;
    Ok(opts)
}

fn reject_unknown_file_keys<T: ServerConfig>(
    file: &ConfigFile,
    opts: &GreptimeOptions<T>,
) -> Result<()> {
    let path = file.path();
    let shape = file_key_shape(opts).map_err(|_| {
        IllegalConfigSnafu {
            msg: format!("{path:?}: could not check for unknown configuration keys"),
        }
        .build()
    })?;
    let keys = file.unknown_keys(&shape);
    ensure!(
        keys.is_empty(),
        IllegalConfigSnafu {
            msg: format!("{path:?}: unknown configuration keys: {}", keys.join(", ")),
        }
    );
    Ok(())
}

fn file_key_shape<T: ServerConfig>(opts: &GreptimeOptions<T>) -> serde_json::Result<Value> {
    // Serde buffers flattened fields such as `storage` and tagged payloads before it
    // matches their keys. Comparing the shapes also checks keys inside those buffers.
    let mut shape = serde_json::to_value(&opts.component)?;
    shape["runtime"] = serde_json::to_value(&opts.runtime)?;
    // Plugin arrays may be filtered or regrouped by the build-specific parser. That
    // parser already handles unrecognized plugin tags independently.
    shape["plugins"] = Value::Null;
    // Empty header maps are omitted on serialization; header names are user-defined.
    shape["logging"]["otlp_headers"] = Value::Null;
    T::include_additional_file_keys(&mut shape)?;
    Ok(shape)
}

/// Adds accepted input keys that do not necessarily appear in serialized options.
pub(crate) trait ServerConfig: Configurable {
    fn include_additional_file_keys(_shape: &mut Value) -> serde_json::Result<()> {
        Ok(())
    }
}

impl ServerConfig for FlownodeOptions {}
impl ServerConfig for FrontendOptions {}

impl ServerConfig for MetasrvOptions {
    fn include_additional_file_keys(shape: &mut Value) -> serde_json::Result<()> {
        // The example places Kafka settings under the default `raft_engine` provider.
        let wal = &mut shape["wal"];
        include_fields(wal, serde_json::to_value(MetasrvKafkaConfig::default())?);
        include_fields(wal, serde_json::to_value(ObjectStoreWalConfig::default())?);
        Ok(())
    }
}

impl ServerConfig for DatanodeOptions {
    fn include_additional_file_keys(shape: &mut Value) -> serde_json::Result<()> {
        include_storage_node_keys(shape)
    }
}

impl ServerConfig for StandaloneOptions {
    fn include_additional_file_keys(shape: &mut Value) -> serde_json::Result<()> {
        include_storage_node_keys(shape)
    }
}

fn include_storage_node_keys(shape: &mut Value) -> serde_json::Result<()> {
    let wal = &mut shape["wal"];
    include_fields(wal, serde_json::to_value(RaftEngineConfig::default())?);
    include_fields(wal, serde_json::to_value(DatanodeKafkaConfig::default())?);
    include_fields(wal, serde_json::to_value(ObjectStoreWalConfig::default())?);
    wal["max_batch_size"] = Value::Null; // Legacy Kafka alias for `max_batch_bytes`.

    for entry in shape["region_engine"].as_array_mut().into_iter().flatten() {
        if let Some(index) = entry
            .get_mut("mito")
            .and_then(|mito| mito.get_mut("inverted_index"))
        {
            // Both options still deserialize but are omitted from config dumps.
            index["intermediate_path"] = Value::Null;
            index["write_buffer_size"] = Value::Null;
        }
    }
    include_storage_provider_keys(&mut shape["storage"])
}

fn include_storage_provider_keys(storage: &mut Value) -> serde_json::Result<()> {
    // Shared configs and the shipped examples can include options for other providers.
    let mut known_fields = Value::Object(Default::default());
    for provider in [
        ObjectStoreConfig::S3(Default::default()),
        ObjectStoreConfig::Oss(Default::default()),
        ObjectStoreConfig::Azblob(Default::default()),
        ObjectStoreConfig::Gcs(Default::default()),
        #[cfg(feature = "hdfs-object-store")]
        ObjectStoreConfig::Hdfs(Default::default()),
        #[cfg(feature = "mysql-object-store")]
        ObjectStoreConfig::Mysql(Default::default()),
    ] {
        let mut provider_shape = serde_json::to_value(provider)?;
        include_credentials(&mut provider_shape);
        include_fields(&mut known_fields, provider_shape);
    }
    // HDFS keys are present in the examples even when that provider isn't compiled in.
    known_fields["name_node"] = Value::Null;
    known_fields["options"] = Value::Null;

    include_credentials(storage);
    for provider in storage["providers"].as_array_mut().into_iter().flatten() {
        include_credentials(provider);
        include_fields(provider, known_fields.clone());
    }
    include_fields(storage, known_fields);
    Ok(())
}

fn include_credentials(provider: &mut Value) {
    // These keys are intentionally absent from serialization to keep secrets out of dumps.
    let keys: &[&str] = match provider["type"].as_str() {
        Some("S3") => &["access_key_id", "secret_access_key"],
        Some("Oss") => &["access_key_id", "access_key_secret"],
        Some("Azblob") => &["account_name", "account_key", "sas_token"],
        Some("Gcs") => &["credential_path", "credential"],
        Some("Mysql") => &["connection_string"],
        _ => &[],
    };
    for key in keys {
        provider[*key] = Value::Null;
    }
}

fn include_fields(shape: &mut Value, additional: Value) {
    if let (Value::Object(shape), Value::Object(additional)) = (shape, additional) {
        for (key, extra) in additional {
            match shape.entry(key) {
                serde_json::map::Entry::Occupied(mut entry) => {
                    include_fields(entry.get_mut(), extra)
                }
                serde_json::map::Entry::Vacant(entry) => {
                    entry.insert(extra);
                }
            }
        }
    }
}
