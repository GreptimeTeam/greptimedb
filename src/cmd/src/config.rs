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

use common_config::{ConfigFile, Configurable};
use common_wal::config::kafka::common::{KafkaClientSasl, KafkaClientSaslConfig, KafkaClientTls};
use common_wal::config::kafka::{DatanodeKafkaConfig, MetasrvKafkaConfig};
use common_wal::config::object_store::ObjectStoreWalConfig;
use common_wal::config::raft_engine::RaftEngineConfig;
use datanode::config::DatanodeOptions;
use flow::FlownodeOptions;
use frontend::frontend::FrontendOptions;
use meta_srv::metasrv::MetasrvOptions;
use object_store::config::ObjectStoreConfig;
use serde_json::Value;
use snafu::ResultExt;
use standalone::options::StandaloneOptions;

use crate::error::{ConfigKeyCheckSnafu, IllegalConfigSnafu, LoadLayeredConfigSnafu, Result};
use crate::options::GreptimeOptions;

/// Loads server options. Keys that the TOML file places where the server does not
/// accept them either fail the load or are logged once logging is initialized,
/// depending on `--strict`.
pub(crate) fn load_server_options<T: ServerConfig>(
    config_file: Option<&str>,
    env_prefix: &str,
    strict: bool,
) -> Result<GreptimeOptions<T>> {
    let Some(path) = config_file else {
        return GreptimeOptions::<T>::load_layered_options(None, env_prefix)
            .context(LoadLayeredConfigSnafu);
    };
    let (opts, file) = GreptimeOptions::<T>::load_layered_options_with_file(path, env_prefix)
        .context(LoadLayeredConfigSnafu)?;
    report_unknown_file_keys(&file, &opts, strict)?;
    Ok(opts)
}

/// Fails on unknown keys with `--strict`, and otherwise defers an error
/// log: the keys are ignored and the affected options keep their default values.
fn report_unknown_file_keys<T: ServerConfig>(
    file: &ConfigFile,
    opts: &GreptimeOptions<T>,
    strict: bool,
) -> Result<()> {
    let path = file.path();
    // Keep the serialization failure as the source: it names the component that could
    // not be checked, which the key list alone cannot.
    let shape = build_file_key_shape(opts).with_context(|_| ConfigKeyCheckSnafu {
        path: path.to_string(),
    })?;
    let keys = file.unknown_keys(&shape);
    if keys.is_empty() {
        return Ok(());
    }
    let keys = keys.join(", ");
    if strict {
        return IllegalConfigSnafu {
            msg: format!("{path:?}: unknown configuration keys: {keys}"),
        }
        .fail();
    }
    crate::options::defer_unknown_config_error(format!(
        "Ignoring unknown configuration keys in {path:?}: {keys}. \
         Start the server with --strict to reject them."
    ));
    Ok(())
}

fn build_file_key_shape<T: ServerConfig>(opts: &GreptimeOptions<T>) -> serde_json::Result<Value> {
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

/// A component whose TOML keys can be checked against the shapes it accepts.
pub(crate) trait ServerConfig: Configurable {
    /// Adds every input key this component accepts that the serialized options do not
    /// show, so the key check recognizes it.
    ///
    /// Serialized options are a lossy view of what Serde accepts. Adding an option with
    /// `#[serde(alias = ...)]`, `#[serde(skip_serializing)]`, a renaming or redacting
    /// serializer, or keeping a retired key as a no-op means the key has to be added
    /// here too, or `--strict` rejects a valid file. The same holds for options of a
    /// backend variant that is not selected and for maps whose keys belong to the user.
    /// Only key paths are compared; values are never read.
    fn include_additional_file_keys(_shape: &mut Value) -> serde_json::Result<()> {
        Ok(())
    }
}

impl ServerConfig for FlownodeOptions {}

impl ServerConfig for FrontendOptions {
    fn include_additional_file_keys(shape: &mut Value) -> serde_json::Result<()> {
        include_retired_histogram_keys(shape);
        Ok(())
    }
}

impl ServerConfig for MetasrvOptions {
    fn include_additional_file_keys(shape: &mut Value) -> serde_json::Result<()> {
        // The example places Kafka settings under the default `raft_engine` provider.
        let wal = &mut shape["wal"];
        merge_missing_fields(wal, serde_json::to_value(MetasrvKafkaConfig::default())?);
        merge_missing_fields(wal, serde_json::to_value(ObjectStoreWalConfig::default())?);
        include_kafka_security_keys(wal)
    }
}

impl ServerConfig for DatanodeOptions {
    fn include_additional_file_keys(shape: &mut Value) -> serde_json::Result<()> {
        include_storage_node_keys(shape)
    }
}

impl ServerConfig for StandaloneOptions {
    fn include_additional_file_keys(shape: &mut Value) -> serde_json::Result<()> {
        include_retired_histogram_keys(shape);
        include_storage_node_keys(shape)
    }
}

fn include_retired_histogram_keys(shape: &mut Value) {
    // The retired histogram flags are accepted only for compatibility with existing files.
    shape["otlp"]["experimental_enable_exponential_histogram"] = Value::Null;
    shape["prom_store"]["experimental_enable_prometheus_native_histogram"] = Value::Null;
}

fn include_storage_node_keys(shape: &mut Value) -> serde_json::Result<()> {
    let wal = &mut shape["wal"];
    merge_missing_fields(wal, serde_json::to_value(RaftEngineConfig::default())?);
    merge_missing_fields(wal, serde_json::to_value(DatanodeKafkaConfig::default())?);
    merge_missing_fields(wal, serde_json::to_value(ObjectStoreWalConfig::default())?);
    include_kafka_security_keys(wal)?;
    // Removed with the WAL index (#9563); both keys stay accepted as no-ops.
    wal["create_index"] = Value::Null;
    wal["dump_index_interval"] = Value::Null;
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
        if let Some(metric) = entry.get_mut("metric") {
            // The metric engine always uses sparse primary key encoding.
            metric["sparse_primary_key_encoding"] = Value::Null;
        }
    }
    include_storage_provider_keys(&mut shape["storage"])
}

fn include_kafka_security_keys(wal: &mut Value) -> serde_json::Result<()> {
    // Kafka defaults to `None` for both sections, but even inactive sections need
    // a shape to check nested keys.
    if wal["tls"].is_null() {
        wal["tls"] = serde_json::to_value(KafkaClientTls {
            server_ca_cert_path: None,
            client_cert_path: None,
            client_key_path: None,
        })?;
    }
    if wal["sasl"].is_null() {
        // All supported mechanisms have the same fields.
        wal["sasl"] = serde_json::to_value(KafkaClientSasl {
            config: KafkaClientSaslConfig::Plain {
                username: String::new(),
                password: String::new(),
            },
        })?;
    }
    Ok(())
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
        merge_missing_fields(&mut known_fields, provider_shape);
    }
    // HDFS keys are present in the examples even when that provider isn't compiled in.
    known_fields["name_node"] = Value::Null;
    known_fields["options"] = Value::Null;

    include_credentials(storage);
    for provider in storage["providers"].as_array_mut().into_iter().flatten() {
        include_credentials(provider);
        merge_missing_fields(provider, known_fields.clone());
    }
    merge_missing_fields(storage, known_fields);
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

fn merge_missing_fields(shape: &mut Value, additional: Value) {
    if let (Value::Object(shape), Value::Object(additional)) = (shape, additional) {
        for (key, extra) in additional {
            match shape.entry(key) {
                serde_json::map::Entry::Occupied(mut entry) => {
                    merge_missing_fields(entry.get_mut(), extra)
                }
                serde_json::map::Entry::Vacant(entry) => {
                    entry.insert(extra);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use common_test_util::find_workspace_path;
    use common_test_util::temp_dir::create_named_temp_file;
    use datanode::config::RegionEngineConfig;
    use mito2::config::MitoConfig;

    use super::*;

    #[test]
    fn test_startup_loader_accepts_shipped_examples() {
        fn load_example<T: ServerConfig>(component: &str) {
            let path = find_workspace_path(&format!("config/{component}.example.toml"));
            load_server_options::<T>(
                Some(path.to_str().unwrap()),
                "SERVER_CONFIG_EXAMPLE_TEST",
                true,
            )
            .unwrap_or_else(|error| panic!("{component}: {error:?}"));
        }

        load_example::<DatanodeOptions>("datanode");
        load_example::<FlownodeOptions>("flownode");
        load_example::<FrontendOptions>("frontend");
        load_example::<MetasrvOptions>("metasrv");
        load_example::<StandaloneOptions>("standalone");
    }

    #[test]
    fn test_startup_loader_defers_unknown_keys_unless_strict() {
        let mut file = create_named_temp_file();
        write!(file, "[storage]\nwrite_cache_size = \"20GiB\"").unwrap();
        let path = file.path().to_str().unwrap();
        let env_prefix = "SERVER_CONFIG_UNKNOWN_KEY_TEST";
        crate::options::take_unknown_config_errors();

        let opts = load_server_options::<DatanodeOptions>(Some(path), env_prefix, false).unwrap();
        // The misplaced key is ignored, so the write cache keeps its default size.
        let mito = opts
            .component
            .region_engine
            .iter()
            .find_map(|engine| match engine {
                RegionEngineConfig::Mito(mito) => Some(mito),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            mito.write_cache_size,
            MitoConfig::default().write_cache_size
        );
        let errors = crate::options::take_unknown_config_errors();
        // The error log names the keys and the flag, never the values.
        assert!(
            errors.iter().any(|error| {
                error.contains("storage.write_cache_size")
                    && error.contains("--strict")
                    && !error.contains("20GiB")
            }),
            "{errors:?}"
        );

        let error = load_server_options::<DatanodeOptions>(Some(path), env_prefix, true)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("unknown configuration keys: storage.write_cache_size"),
            "{error}"
        );
    }
}
