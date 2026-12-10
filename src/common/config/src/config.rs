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

use config::{Config, ConfigError, Environment, File, FileFormat, Source, Value, ValueKind};
use serde::Serialize;
use serde::de::{DeserializeOwned, IgnoredAny};
use serde_json::Value as JsonValue;
use snafu::ResultExt;

use crate::error::{
    LoadLayeredConfigSnafu, Result, SerdeJsonSnafu, TaggedSeqNotTopLevelSnafu, TomlFormatSnafu,
};
use crate::tagged_seq::TaggedSeqEnvSource;

/// Separator for environment variables. For example, `DATANODE__STORAGE__MANIFEST__CHECKPOINT_MARGIN`.
pub const ENV_VAR_SEP: &str = "__";

/// Separator for list values in environment variables. For example, `localhost:3001,localhost:3002,localhost:3003`.
pub const ENV_LIST_SEP: &str = ",";

/// Configuration trait defines the common interface for configuration that can be loaded from multiple sources and serialized to TOML.
pub trait Configurable: Serialize + DeserializeOwned + Default + Sized {
    /// Load the configuration from multiple sources and merge them.
    /// The precedence order is: config file > environment variables > default values.
    /// `env_prefix` is the prefix of environment variables, e.g. "FRONTEND__xxx".
    /// The function will use dunder(double underscore) `__` as the separator for environment variables, for example:
    /// `DATANODE__STORAGE__MANIFEST__CHECKPOINT_MARGIN` will be mapped to `DatanodeOptions.storage.manifest.checkpoint_margin` field in the configuration.
    /// `list_keys` is the list of keys that should be parsed as a list, for example, you can pass `Some(&["meta_client_options.metasrv_addrs"]` to parse `GREPTIMEDB_METASRV__META_CLIENT_OPTIONS__METASRV_ADDRS` as a list.
    /// The function will use comma `,` as the separator for list values, for example: `127.0.0.1:3001,127.0.0.1:3002,127.0.0.1:3003`.
    fn load_layered_options(config_file: Option<&str>, env_prefix: &str) -> Result<Self> {
        load_options(
            config_file.map(|path| File::new(path, FileFormat::Toml)),
            env_prefix,
        )
    }

    /// Loads options from a TOML file and retains that source for diagnostics. The file is
    /// read once, so diagnostics reflect the same input as the loaded options.
    fn load_layered_options_with_file(
        config_file: &str,
        env_prefix: &str,
    ) -> Result<(Self, ConfigFile)> {
        let file = ConfigFile::read(config_file)?;
        let options = load_options(Some(file.source.clone()), env_prefix)?;
        Ok((options, file))
    }

    /// Validate(and possibly sanitize) the configuration.
    fn validate_sanitize(&mut self) -> Result<()> {
        Ok(())
    }

    /// List of toml keys that should be parsed as a list.
    fn env_list_keys() -> Option<&'static [&'static str]> {
        None
    }

    /// Keys whose value is a sequence of single-key tagged tables (e.g. `region_engine`,
    /// serialized from `Vec<Enum>` with externally tagged variants). Environment variables
    /// address them by tag name (`KEY__<TAG>__<FIELD>`) instead of numeric index, and the
    /// overrides are merged onto the corresponding default entries.
    ///
    /// Keys must name a **top-level** field of the options struct: the default entries to
    /// merge onto are looked up by literal key in the serialized defaults, so a dotted key is
    /// rejected instead of silently leaving the defaults out of the merged sequence.
    ///
    /// A configuration file that configures such a key as a whole replaces the merged value,
    /// so the environment variables for it are ineffective then and the file has to spell out
    /// every entry it wants.
    fn env_tagged_seq_keys() -> Option<&'static [&'static str]> {
        None
    }

    /// Serialize the configuration to a TOML string.
    fn to_toml(&self) -> Result<String> {
        toml::to_string(&self).context(TomlFormatSnafu)
    }
}

/// The TOML source used to load a configuration, without defaults or environment variables.
pub struct ConfigFile {
    path: String,
    source: Config,
}

impl ConfigFile {
    fn read(path: &str) -> Result<Self> {
        let fields = File::new(path, FileFormat::Toml)
            .collect()
            .context(LoadLayeredConfigSnafu)?;
        let mut source = Config::default();
        source.cache = Value::new(None, ValueKind::Table(fields));
        Ok(Self {
            path: path.to_string(),
            source,
        })
    }

    /// The file path supplied when loading the configuration.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// After deserialization succeeds, checks the file against the recognized shape and
    /// returns the sorted unknown key paths. Scalars in the shape (including `null`) are
    /// opaque; arrays of tables are checked entry by entry.
    pub fn unknown_keys(&self, shape: &JsonValue) -> Vec<String> {
        let mut keys = Vec::new();
        collect_unknown_keys(&self.source.cache, shape, "", &mut keys);
        keys.sort_unstable();
        keys
    }
}

fn load_options<T: Configurable>(
    file: Option<impl Source + Send + Sync + 'static>,
    env_prefix: &str,
) -> Result<T> {
    let default_opts = T::default();

    let env_source = {
        let mut env = Environment::default();

        if !env_prefix.is_empty() {
            env = env.prefix(env_prefix);
        }

        if let Some(list_keys) = T::env_list_keys() {
            env = env.list_separator(ENV_LIST_SEP);
            for key in list_keys {
                env = env.with_list_parse_key(key);
            }
        }

        env.try_parsing(true)
            .separator(ENV_VAR_SEP)
            .ignore_empty(false)
    };

    // Workaround: replacement for `Config::try_from(&default_opts)` because
    // `ConfigSerializer` cannot handle empty structs contained in a sequence.
    // See: https://github.com/mehcode/config-rs/issues/461
    let json_str = serde_json::to_string(&default_opts).context(SerdeJsonSnafu)?;
    let default_config = File::from_str(&json_str, FileFormat::Json);
    let mut layered_config = Config::builder().add_source(default_config);

    // A sequence of tagged tables cannot be addressed by plain dotted env keys: the path
    // walk of `config` drops the default sequence. Such keys are merged onto the default
    // entries by tag name instead.
    layered_config = match T::env_tagged_seq_keys() {
        Some(keys) if !keys.is_empty() => {
            // A dotted key cannot match the literal keys in the serialized defaults.
            if let Some(key) = keys.iter().find(|key| key.contains('.')) {
                return TaggedSeqNotTopLevelSnafu {
                    key: (*key).to_string(),
                }
                .fail();
            }

            let defaults = serde_json::to_value(&default_opts).context(SerdeJsonSnafu)?;
            layered_config.add_source(TaggedSeqEnvSource::new(env_source, keys, &defaults))
        }
        _ => layered_config.add_source(env_source),
    };

    if let Some(file) = file {
        layered_config = layered_config.add_source(file);
    }

    let mut opts: T = layered_config
        .build()
        .and_then(|layered| layered.try_deserialize())
        .context(LoadLayeredConfigSnafu)?;
    opts.validate_sanitize()?;
    Ok(opts)
}

fn collect_unknown_keys(input: &Value, shape: &JsonValue, path: &str, keys: &mut Vec<String>) {
    match (&input.kind, shape) {
        (ValueKind::Table(fields), JsonValue::Object(known)) => {
            for (key, input) in fields {
                let field_shape = known.get(key).or_else(|| {
                    // config-rs parses root source keys as paths but keeps nested keys literal.
                    if path.is_empty() && key.contains(['.', '[']) {
                        shape_at_source_path(shape, key, input)
                    } else {
                        None
                    }
                });
                let path = field_path(path, key);
                if let Some(shape) = field_shape {
                    collect_unknown_keys(input, shape, &path, keys);
                } else {
                    keys.push(path);
                }
            }
        }
        // A single-key table is the other accepted spelling of an enum, e.g.
        // `mode = { require = {} }`. The name of that one key is the variant.
        (ValueKind::Table(fields), JsonValue::String(_)) if fields.len() == 1 => {}
        (ValueKind::Array(entries), JsonValue::Array(shapes)) => {
            for (index, (input, shape)) in entries.iter().zip(shapes).enumerate() {
                collect_unknown_keys(input, shape, &format!("{path}[{index}]"), keys);
            }
        }
        // A struct also deserializes from a sequence, but its field names and their
        // declaration order are not recoverable from the serialized table, so keys
        // inside such a sequence cannot be checked. Reject the sequence rather than
        // silently skipping a typo, and name the spelling so the fix is obvious.
        (ValueKind::Array(_), JsonValue::Object(_)) => {
            keys.push(format!("{path} (as a sequence; use a named table instead)"));
        }
        _ => {}
    }
}

fn shape_at_source_path<'a>(
    mut shape: &'a JsonValue,
    mut path: &str,
    input: &Value,
) -> Option<&'a JsonValue> {
    // A lookup on empty config distinguishes a parsed path from a literal root key.
    // Resolve it against the shape with bounds checks for relative array indices.
    if !matches!(
        Config::default().get::<IgnoredAny>(path),
        Err(ConfigError::NotFound(_))
    ) {
        return None;
    }

    while !path.is_empty() && !shape.is_null() {
        if let Some(indexed) = path.strip_prefix('[') {
            let (index, tail) = indexed.split_once(']')?;
            // A struct also deserializes from a sequence by position, but a serialized
            // table does not record the declaration order an index would map to, so the
            // contents cannot be checked. Reject the positional spelling instead of
            // accepting its fields unchecked. Returning `None` reports the key.
            let entries = shape.as_array()?;
            // An index into a real sequence introduces no field name, and a set can
            // serialize fewer entries than the input has.
            if tail.is_empty() && !matches!(input.kind, ValueKind::Table(_) | ValueKind::Array(_)) {
                return Some(&JsonValue::Null);
            }
            let index = index.trim().parse::<isize>().ok()?;
            let index = if index.is_negative() {
                entries.len().checked_sub(index.unsigned_abs())?
            } else {
                index as usize
            };
            shape = entries.get(index)?;
            path = tail;
        } else {
            let keys = path.strip_prefix('.').unwrap_or(path);
            let (key, tail) = keys.split_at(keys.find(['.', '[']).unwrap_or(keys.len()));
            shape = shape.get(key)?;
            path = tail;
            // The remaining segments name an enum variant, the quoted spelling of
            // `mode = { require = {} }`. The loader has already checked the variant name.
            if shape.is_string() {
                return Some(&JsonValue::Null);
            }
        }
    }
    Some(shape)
}

fn field_path(parent: &str, key: &str) -> String {
    let key = if !key.is_empty()
        && key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
    {
        key.to_string()
    } else {
        format!("{key:?}")
    };
    if parent.is_empty() {
        key
    } else {
        format!("{parent}.{key}")
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::time::Duration;

    use common_base::readable_size::ReadableSize;
    use common_telemetry::logging::LoggingOptions;
    use common_test_util::temp_dir::create_named_temp_file;
    use common_wal::config::DatanodeWalConfig;
    use datanode::config::StorageConfig;
    use meta_client::MetaClientOptions;
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Debug, Serialize, Deserialize, Default)]
    struct TestDatanodeConfig {
        node_id: Option<u64>,
        logging: LoggingOptions,
        meta_client: Option<MetaClientOptions>,
        wal: DatanodeWalConfig,
        storage: StorageConfig,
    }

    impl Configurable for TestDatanodeConfig {
        fn env_list_keys() -> Option<&'static [&'static str]> {
            Some(&["meta_client.metasrv_addrs"])
        }
    }

    #[test]
    fn test_load_layered_options() {
        let mut file = create_named_temp_file();
        let toml_str = r#"
            enable_memory_catalog = false
            rpc_addr = "127.0.0.1:3001"
            rpc_hostname = "127.0.0.1"
            rpc_runtime_size = 8
            mysql_addr = "127.0.0.1:4406"
            mysql_runtime_size = 2

            [meta_client]
            timeout = "3s"
            connect_timeout = "5s"
            tcp_nodelay = true

            [wal]
            provider = "raft_engine"
            dir = "./greptimedb_data/wal"
            file_size = "1GB"
            purge_threshold = "50GB"
            purge_interval = "10m"
            read_batch_size = 128
            sync_write = false

            [logging]
            level = "debug"
            dir = "./greptimedb_data/test/logs"
        "#;
        write!(file, "{}", toml_str).unwrap();

        let env_prefix = "DATANODE_UT";
        temp_env::with_vars(
            // The following environment variables will be used to override the values in the config file.
            [
                (
                    // storage.type = S3
                    [
                        env_prefix.to_string(),
                        "storage".to_uppercase(),
                        "type".to_uppercase(),
                    ]
                    .join(ENV_VAR_SEP),
                    Some("S3"),
                ),
                (
                    // storage.bucket = mybucket
                    [
                        env_prefix.to_string(),
                        "storage".to_uppercase(),
                        "bucket".to_uppercase(),
                    ]
                    .join(ENV_VAR_SEP),
                    Some("mybucket"),
                ),
                (
                    // wal.dir = /other/wal/dir
                    [
                        env_prefix.to_string(),
                        "wal".to_uppercase(),
                        "dir".to_uppercase(),
                    ]
                    .join(ENV_VAR_SEP),
                    Some("/other/wal/dir"),
                ),
                (
                    // meta_client.metasrv_addrs = 127.0.0.1:3001,127.0.0.1:3002,127.0.0.1:3003
                    [
                        env_prefix.to_string(),
                        "meta_client".to_uppercase(),
                        "metasrv_addrs".to_uppercase(),
                    ]
                    .join(ENV_VAR_SEP),
                    Some("127.0.0.1:3001,127.0.0.1:3002,127.0.0.1:3003"),
                ),
            ],
            || {
                let opts = TestDatanodeConfig::load_layered_options(
                    Some(file.path().to_str().unwrap()),
                    env_prefix,
                )
                .unwrap();

                // Check the configs from environment variables.
                match &opts.storage.store {
                    object_store::config::ObjectStoreConfig::S3(s3_config) => {
                        assert_eq!(s3_config.connection.bucket, "mybucket".to_string());
                    }
                    _ => panic!("unexpected store type"),
                }
                assert_eq!(
                    opts.meta_client.unwrap().metasrv_addrs,
                    vec![
                        "127.0.0.1:3001".to_string(),
                        "127.0.0.1:3002".to_string(),
                        "127.0.0.1:3003".to_string()
                    ]
                );

                // Should be the values from config file, not environment variables.
                let DatanodeWalConfig::RaftEngine(raft_engine_config) = opts.wal else {
                    unreachable!()
                };
                assert_eq!(raft_engine_config.dir.unwrap(), "./greptimedb_data/wal");

                // Should be default values.
                assert_eq!(opts.node_id, None);
            },
        );
    }

    #[derive(Debug, Serialize, Deserialize, Default)]
    struct SimpleConfig {
        name: Option<String>,
        prefix: Option<String>,
    }

    impl Configurable for SimpleConfig {}

    #[test]
    fn test_empty_env_var_is_not_ignored() {
        let env_prefix = "SIMPLE_CFG_UT";
        temp_env::with_vars(
            [(
                [env_prefix.to_string(), "PREFIX".to_string()].join(ENV_VAR_SEP),
                Some(""),
            )],
            || {
                let opts = SimpleConfig::load_layered_options(None, env_prefix).unwrap();
                // With ignore_empty(false), an empty env var should yield Some("")
                // rather than None (which was the previous behavior with ignore_empty(true)).
                assert_eq!(opts.prefix, Some("".to_string()));
                // Unset env var should remain None.
                assert_eq!(opts.name, None);
            },
        );
    }

    /// A sequence of single-key tagged tables, the shape of `Vec<Enum>` with externally
    /// tagged variants.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(default)]
    struct TestIndexConfig {
        aux_path: String,
        cache_percent: u8,
    }

    impl Default for TestIndexConfig {
        fn default() -> Self {
            Self {
                aux_path: "/default/aux".to_string(),
                cache_percent: 30,
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(default)]
    struct TestMitoConfig {
        global_write_buffer_size: ReadableSize,
        global_write_buffer_reject_size: ReadableSize,
        index: TestIndexConfig,
    }

    impl Default for TestMitoConfig {
        fn default() -> Self {
            Self {
                global_write_buffer_size: ReadableSize::mb(64),
                global_write_buffer_reject_size: ReadableSize::gb(2),
                index: TestIndexConfig::default(),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(default)]
    struct TestFileConfig {
        data_dir: String,
    }

    impl Default for TestFileConfig {
        fn default() -> Self {
            Self {
                data_dir: "/default/data".to_string(),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(default)]
    struct TestMetricConfig {
        #[serde(with = "humantime_serde")]
        flush_metadata_region_interval: Duration,
    }

    impl Default for TestMetricConfig {
        fn default() -> Self {
            Self {
                flush_metadata_region_interval: Duration::from_secs(30),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum TestRegionEngine {
        Mito(TestMitoConfig),
        File(TestFileConfig),
        Metric(TestMetricConfig),
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct TestTaggedSeqConfig {
        region_engine: Vec<TestRegionEngine>,
    }

    impl Default for TestTaggedSeqConfig {
        fn default() -> Self {
            Self {
                region_engine: vec![
                    TestRegionEngine::Mito(TestMitoConfig::default()),
                    TestRegionEngine::File(TestFileConfig::default()),
                ],
            }
        }
    }

    impl Configurable for TestTaggedSeqConfig {
        fn env_tagged_seq_keys() -> Option<&'static [&'static str]> {
            Some(&["region_engine"])
        }
    }

    /// A config whose tagged sequence key is not a top-level field.
    #[derive(Debug, Serialize, Deserialize, Default)]
    struct TestDottedKeyConfig {
        region_engine: Vec<TestRegionEngine>,
    }

    impl Configurable for TestDottedKeyConfig {
        fn env_tagged_seq_keys() -> Option<&'static [&'static str]> {
            Some(&["region_engine.mito"])
        }
    }

    fn test_mito(config: &TestTaggedSeqConfig) -> &TestMitoConfig {
        config
            .region_engine
            .iter()
            .find_map(|engine| match engine {
                TestRegionEngine::Mito(config) => Some(config),
                _ => None,
            })
            .expect("the mito entry")
    }

    fn test_metric(config: &TestTaggedSeqConfig) -> &TestMetricConfig {
        config
            .region_engine
            .iter()
            .find_map(|engine| match engine {
                TestRegionEngine::Metric(config) => Some(config),
                _ => None,
            })
            .expect("the metric entry")
    }

    /// Loads with the given prefix and returns the message of the error, including the
    /// source of the layered loading error.
    fn load_error_text(env_prefix: &str) -> String {
        let err = TestTaggedSeqConfig::load_layered_options(None, env_prefix).unwrap_err();
        let mut text = err.to_string();
        let mut source = std::error::Error::source(&err);
        while let Some(error) = source {
            text.push_str(&format!(": {error}"));
            source = std::error::Error::source(error);
        }
        text
    }

    #[test]
    fn test_tagged_seq_env_overrides_a_field() {
        let env_prefix = "TAGGED_SEQ_FIELD_UT";
        let env_key = [
            env_prefix,
            "REGION_ENGINE",
            "MITO",
            "GLOBAL_WRITE_BUFFER_REJECT_SIZE",
        ]
        .join(ENV_VAR_SEP);

        temp_env::with_var(env_key, Some("4GB"), || {
            let opts = TestTaggedSeqConfig::load_layered_options(None, env_prefix).unwrap();
            let defaults = TestTaggedSeqConfig::default();

            // The entries of the sequence that the environment does not mention are intact.
            assert_eq!(opts.region_engine.len(), defaults.region_engine.len());
            assert_eq!(opts.region_engine[1], defaults.region_engine[1]);

            // The addressed field wins, the fields next to it keep their default value.
            let mito = test_mito(&opts);
            assert_eq!(mito.global_write_buffer_reject_size, ReadableSize::gb(4));
            assert_eq!(
                mito.global_write_buffer_size,
                TestMitoConfig::default().global_write_buffer_size
            );
            assert_eq!(mito.index, TestIndexConfig::default());
        });
    }

    #[test]
    fn test_tagged_seq_env_appends_an_entry() {
        let env_prefix = "TAGGED_SEQ_APPEND_UT";
        let env_key = [
            env_prefix,
            "REGION_ENGINE",
            "METRIC",
            "FLUSH_METADATA_REGION_INTERVAL",
        ]
        .join(ENV_VAR_SEP);

        temp_env::with_var(env_key, Some("1m"), || {
            let opts = TestTaggedSeqConfig::load_layered_options(None, env_prefix).unwrap();
            let defaults = TestTaggedSeqConfig::default();

            // The entry is not in the default sequence, so it is appended.
            assert_eq!(opts.region_engine.len(), defaults.region_engine.len() + 1);
            assert_eq!(opts.region_engine[0], defaults.region_engine[0]);
            assert_eq!(opts.region_engine[1], defaults.region_engine[1]);
            assert_eq!(
                test_metric(&opts).flush_metadata_region_interval,
                Duration::from_secs(60)
            );
        });
    }

    #[test]
    fn test_tagged_seq_env_overrides_a_nested_field() {
        let env_prefix = "TAGGED_SEQ_NESTED_UT";
        let env_key = [env_prefix, "REGION_ENGINE", "MITO", "INDEX", "AUX_PATH"].join(ENV_VAR_SEP);

        temp_env::with_var(env_key, Some("/tmp/aux"), || {
            let opts = TestTaggedSeqConfig::load_layered_options(None, env_prefix).unwrap();

            let mito = test_mito(&opts);
            assert_eq!(mito.index.aux_path, "/tmp/aux");
            assert_eq!(
                mito.index.cache_percent,
                TestIndexConfig::default().cache_percent
            );
            assert_eq!(
                mito.global_write_buffer_size,
                TestMitoConfig::default().global_write_buffer_size
            );
        });
    }

    #[test]
    fn test_tagged_seq_env_rejects_whole_key() {
        let env_prefix = "TAGGED_SEQ_NO_TAG_UT";
        let env_key = [env_prefix, "REGION_ENGINE"].join(ENV_VAR_SEP);

        temp_env::with_var(env_key, Some("mito"), || {
            let text = load_error_text(env_prefix);
            assert!(text.contains("region_engine"), "{text}");
            assert!(text.contains("region_engine__<TAG>__<FIELD>"), "{text}");
        });
    }

    #[test]
    fn test_tagged_seq_env_rejects_numeric_index() {
        let env_prefix = "TAGGED_SEQ_NUMERIC_UT";
        let env_key = [
            env_prefix,
            "REGION_ENGINE",
            "0",
            "MITO",
            "GLOBAL_WRITE_BUFFER_SIZE",
        ]
        .join(ENV_VAR_SEP);

        temp_env::with_var(env_key, Some("4GB"), || {
            let text = load_error_text(env_prefix);
            assert!(
                text.contains("region_engine.0.mito.global_write_buffer_size"),
                "{text}"
            );
            assert!(text.contains("addressed by tag name"), "{text}");
        });
    }

    #[test]
    fn test_tagged_seq_env_rejects_scalar_and_field_under_same_key() {
        let env_prefix = "TAGGED_SEQ_NOT_A_TABLE_UT";
        let whole_key = [env_prefix, "REGION_ENGINE", "MITO", "INDEX"].join(ENV_VAR_SEP);
        let below_key =
            [env_prefix, "REGION_ENGINE", "MITO", "INDEX", "AUX_PATH"].join(ENV_VAR_SEP);

        temp_env::with_vars(
            [
                (whole_key, Some("not-a-table")),
                (below_key, Some("/tmp/aux")),
            ],
            || {
                // One variable sets `index` as a whole, another sets a field below it. The
                // conflict is reported as such instead of failing later inside serde with a
                // type error that does not name the variables involved.
                let text = load_error_text(env_prefix);
                assert!(
                    text.contains("another environment variable sets 'region_engine.mito.index'"),
                    "{text}"
                );
                assert!(text.contains("region_engine.mito.index.aux_path"), "{text}");
            },
        );
    }

    #[test]
    fn test_tagged_seq_env_rejects_signed_and_float_indices() {
        for index in ["-1", "+1", "1e3"] {
            let env_prefix = "TAGGED_SEQ_INDEX_SHAPE_UT";
            let env_key = [
                env_prefix,
                "REGION_ENGINE",
                index,
                "MITO",
                "GLOBAL_WRITE_BUFFER_SIZE",
            ]
            .join(ENV_VAR_SEP);

            temp_env::with_var(env_key, Some("4GB"), || {
                let text = load_error_text(env_prefix);
                assert!(text.contains("addressed by tag name"), "{index}: {text}");
            });
        }
    }

    #[test]
    fn test_tagged_seq_env_rejects_tag_without_field() {
        let env_prefix = "TAGGED_SEQ_NO_FIELD_UT";
        let env_key = [env_prefix, "REGION_ENGINE", "MITO"].join(ENV_VAR_SEP);

        temp_env::with_var(env_key, Some("mito"), || {
            let text = load_error_text(env_prefix);
            assert!(text.contains("region_engine.mito"), "{text}");
            assert!(text.contains("region_engine__<TAG>__<FIELD>"), "{text}");
        });
    }

    #[test]
    fn test_tagged_seq_env_rejects_field_below_scalar_default() {
        // The `data_dir` field of the file engine defaults to a string, so nothing can be set
        // below it.
        let env_prefix = "TAGGED_SEQ_SCALAR_DEFAULT_UT";
        let env_key = [env_prefix, "REGION_ENGINE", "FILE", "DATA_DIR", "SUB"].join(ENV_VAR_SEP);

        temp_env::with_var(env_key, Some("/tmp/sub"), || {
            let text = load_error_text(env_prefix);
            assert!(text.contains("region_engine.file.data_dir"), "{text}");
            assert!(text.contains("default value is not a table"), "{text}");
        });
    }

    #[test]
    fn test_tagged_seq_env_type_error_names_the_environment() {
        let env_prefix = "TAGGED_SEQ_TYPE_ERROR_UT";
        let env_key = [
            env_prefix,
            "REGION_ENGINE",
            "MITO",
            "INDEX",
            "CACHE_PERCENT",
        ]
        .join(ENV_VAR_SEP);

        temp_env::with_var(env_key, Some("not-a-number"), || {
            // The override replaces the default value as the environment collected it, so the
            // type error still says where that value comes from.
            let text = load_error_text(env_prefix);
            assert!(text.contains("in the environment"), "{text}");
        });
    }

    #[test]
    fn test_tagged_seq_key_must_be_top_level() {
        let err = TestDottedKeyConfig::load_layered_options(None, "TAGGED_SEQ_DOTTED_KEY_UT")
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("region_engine.mito"), "{text}");
        assert!(text.contains("top-level"), "{text}");
    }

    /// The expected `unknown_keys` result for `keys`.
    fn expected(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|key| (*key).to_string()).collect()
    }

    /// Reports the unknown keys of `toml` against `shape`.
    fn unknown_keys(toml: &str, shape: serde_json::Value) -> Vec<String> {
        let mut file = create_named_temp_file();
        file.write_all(toml.as_bytes()).unwrap();
        ConfigFile::read(file.path().to_str().unwrap())
            .unwrap()
            .unknown_keys(&shape)
    }

    #[test]
    fn test_root_key_is_read_as_a_path_only_at_the_root() {
        let shape = serde_json::json!({"logging": {"level": null}});
        // A root key with a dot is a path, so it names the nested field.
        assert_eq!(
            unknown_keys(r#""logging.level" = "warn""#, shape.clone()),
            expected(&[])
        );

        // Nested keys stay literal, so a quoted dotted key is one key, not a path.
        let nested = serde_json::json!({"logging": {"level": {"dot": null}}});
        assert_eq!(
            unknown_keys("[logging]\n\"level.dot\" = 1", nested),
            expected(&["logging.\"level.dot\""])
        );
    }

    #[test]
    fn test_root_path_with_unknown_field_is_reported() {
        let shape = serde_json::json!({"logging": {"level": null}});
        assert_eq!(
            unknown_keys(r#""logging.level_override" = "warn""#, shape),
            expected(&["\"logging.level_override\""])
        );
    }

    #[test]
    fn test_root_key_that_is_not_a_path_is_reported() {
        // `+1` is not a path config-rs can parse, so the key stays literal.
        let shape = serde_json::json!({"items": [{"name": null}]});
        assert_eq!(
            unknown_keys(r#""items[+1].name" = 1"#, shape),
            expected(&["\"items[+1].name\""])
        );
    }

    #[test]
    fn test_path_index_is_resolved_against_the_sequence() {
        let shape = serde_json::json!({"items": [{"name": null}, {"name": null}]});
        assert_eq!(
            unknown_keys(r#""items[-1].name" = 1"#, shape.clone()),
            expected(&[])
        );
        assert_eq!(
            unknown_keys(r#""items[1].name" = 1"#, shape.clone()),
            expected(&[])
        );
        // Out of range.
        assert_eq!(
            unknown_keys(r#""items[2].name" = 1"#, shape.clone()),
            expected(&["\"items[2].name\""])
        );
        // Known index, unknown field.
        assert_eq!(
            unknown_keys(r#""items[0].label" = 1"#, shape),
            expected(&["\"items[0].label\""])
        );
    }

    #[test]
    fn test_single_key_table_is_an_enum_variant() {
        let shape = serde_json::json!({"mysql": {"tls": {"mode": "disable"}}});
        assert_eq!(
            unknown_keys("[mysql.tls]\nmode = { require = {} }", shape.clone()),
            expected(&[])
        );
        assert_eq!(
            unknown_keys(r#""mysql.tls.mode.require" = {}"#, shape),
            expected(&[])
        );
    }

    #[test]
    fn test_positional_struct_is_reported_in_both_spellings() {
        let shape = serde_json::json!({"runtime": {"global_rt_size": 4}});
        assert_eq!(
            unknown_keys("runtime = [4]", shape.clone()),
            expected(&["runtime (as a sequence; use a named table instead)"])
        );
        assert_eq!(
            unknown_keys(r#""runtime[0]" = 4"#, shape),
            expected(&["\"runtime[0]\""])
        );
    }

    #[test]
    fn test_unknown_keys_are_sorted_and_quoted() {
        let shape = serde_json::json!({"logging": {}});
        assert_eq!(
            unknown_keys("[logging]\nzeta = 1\nalpha_key = 2", shape),
            expected(&["logging.alpha_key", "logging.zeta"])
        );
    }
}
