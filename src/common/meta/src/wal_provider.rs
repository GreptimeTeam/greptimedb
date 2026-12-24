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

mod selector;
pub(crate) mod topic_creator;
mod topic_manager;
pub(crate) mod topic_pool;

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use common_procedure::Context as ProcedureContext;
use common_procedure::local::DynamicKeyLockGuard;
use common_wal::config::MetasrvWalConfig;
use common_wal::options::{KafkaWalOptions, ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use snafu::ensure;
use store_api::storage::{RegionId, RegionNumber};

use crate::ddl::allocator::wal_options::WalOptionsAllocator;
#[cfg(feature = "enterprise")]
use crate::error::InvalidObjectStoreWalPrefixSnafu;
use crate::error::{InvalidTopicNamePrefixSnafu, Result};
use crate::key::topic_name::TopicNameKey;
use crate::key::{TOPIC_NAME_PATTERN_REGEX, TableMetadataManagerRef};
use crate::kv_backend::KvBackendRef;
use crate::leadership_notifier::LeadershipChangeListener;
use crate::lock_key::RemoteWalLock;
pub use crate::wal_provider::topic_creator::{build_kafka_client, build_kafka_topic_creator};
use crate::wal_provider::topic_pool::KafkaTopicPool;

/// WAL options allocated for each region.
pub type RegionWalOptions = HashMap<RegionNumber, WalOptions>;

/// Returns remote WAL topics referenced by region WAL options.
pub fn remote_wal_topics(region_wal_options: &RegionWalOptions) -> Vec<&str> {
    region_wal_options
        .values()
        .filter_map(|wal_options| match wal_options {
            WalOptions::Kafka(kafka_options) => Some(kafka_options.topic.as_str()),
            _ => None,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Acquires per-topic read locks for remote WAL topics.
pub async fn acquire_remote_wal_read_locks(
    ctx: &ProcedureContext,
    region_wal_options: &RegionWalOptions,
) -> Vec<DynamicKeyLockGuard> {
    let topics = remote_wal_topics(region_wal_options)
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    let mut guards = Vec::with_capacity(topics.len());
    for topic in topics {
        let guard = ctx
            .provider
            .acquire_lock(&(RemoteWalLock::Read(topic).into()))
            .await;
        guards.push(guard);
    }
    guards
}

/// Refreshes initial pruned entry ids for Kafka WAL options.
pub async fn refresh_initial_pruned_entry_ids(
    table_metadata_manager: &TableMetadataManagerRef,
    region_wal_options: &mut RegionWalOptions,
) -> Result<()> {
    let topics = remote_wal_topics(region_wal_options);
    if topics.is_empty() {
        return Ok(());
    }

    let topic_values = table_metadata_manager
        .topic_name_manager()
        .batch_get(
            topics
                .iter()
                .map(|topic| TopicNameKey::new(topic))
                .collect(),
        )
        .await?;

    for wal_options in region_wal_options.values_mut() {
        let WalOptions::Kafka(kafka_options) = wal_options else {
            continue;
        };
        kafka_options.initial_pruned_entry_id = Some(
            topic_values
                .get(&kafka_options.topic)
                .map(|value| value.pruned_entry_id)
                .unwrap_or_default(),
        );
    }

    Ok(())
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WalOptionsCompat {
    Encoded(String),
    Structured(WalOptions),
}

fn deserialize_region_wal_options<E>(
    values: HashMap<String, WalOptionsCompat>,
) -> std::result::Result<RegionWalOptions, E>
where
    E: serde::de::Error,
{
    values
        .into_iter()
        .map(|(region_number, wal_options)| {
            let region_number = region_number.parse::<RegionNumber>().map_err(|err| {
                E::custom(format!(
                    "invalid region number in region_wal_options: {region_number}, err: {err}"
                ))
            })?;
            let wal_options = match wal_options {
                WalOptionsCompat::Encoded(encoded) => serde_json::from_str(&encoded).map_err(|err| {
                    E::custom(format!(
                        "failed to decode legacy wal options for region {region_number}: {encoded}, err: {err}"
                    ))
                })?,
                WalOptionsCompat::Structured(wal_options) => wal_options,
            };
            Ok((region_number, wal_options))
        })
        .collect()
}

fn serialize_region_wal_options<S>(
    value: &RegionWalOptions,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let values = value
        .iter()
        .map(|(region_number, wal_options)| {
            serde_json::to_string(wal_options).map(|encoded| (*region_number, encoded))
        })
        .collect::<std::result::Result<HashMap<_, _>, _>>()
        .map_err(serde::ser::Error::custom)?;
    values.serialize(serializer)
}

/// Serde helpers for [`RegionWalOptions`] persisted in metadata.
///
/// Metadata writes WAL options as JSON strings encoded from [`WalOptions`] for
/// compatibility. The deserializer also accepts structured JSON objects.
pub mod region_wal_options_serde {
    use super::*;

    /// Serializes region WAL options as encoded JSON strings.
    pub fn serialize<S>(
        value: &RegionWalOptions,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serialize_region_wal_options(value, serializer)
    }

    /// Deserializes region WAL options from either structured or legacy encoded form.
    pub fn deserialize<'de, D>(deserializer: D) -> std::result::Result<RegionWalOptions, D::Error>
    where
        D: Deserializer<'de>,
    {
        let values = HashMap::<String, WalOptionsCompat>::deserialize(deserializer)?;
        deserialize_region_wal_options(values)
    }
}

/// Serde helpers for optional [`RegionWalOptions`] persisted in procedure state.
pub mod optional_region_wal_options_serde {
    use super::*;

    /// Serializes optional region WAL options as encoded JSON strings.
    pub fn serialize<S>(
        value: &Option<RegionWalOptions>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(value) => serialize_region_wal_options(value, serializer),
            None => serializer.serialize_none(),
        }
    }

    /// Deserializes optional region WAL options from structured or legacy encoded form.
    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> std::result::Result<Option<RegionWalOptions>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let Some(values) = Option::<HashMap<String, WalOptionsCompat>>::deserialize(deserializer)?
        else {
            return Ok(None);
        };

        deserialize_region_wal_options(values).map(Some)
    }
}

/// Provides wal options in region granularity.
#[derive(Default, Debug)]
pub enum WalProvider {
    #[default]
    RaftEngine,
    Kafka(KafkaTopicPool),
    ObjectStore {
        prefix: String,
    },
}

/// Arc wrapper of WalProvider.
pub type WalProviderRef = Arc<WalProvider>;

#[async_trait::async_trait]
impl WalOptionsAllocator for WalProvider {
    async fn allocate(
        &self,
        region_numbers: &[RegionNumber],
        skip_wal: bool,
    ) -> Result<RegionWalOptions> {
        let wal_options = self.alloc_batch(region_numbers.len(), skip_wal).await?;

        Ok(region_numbers.iter().copied().zip(wal_options).collect())
    }
}

impl WalProvider {
    /// Tries to start the provider.
    pub async fn start(&self) -> Result<()> {
        match self {
            Self::RaftEngine | Self::ObjectStore { .. } => Ok(()),
            Self::Kafka(kafka_topic_manager) => kafka_topic_manager.activate().await,
        }
    }

    /// Allocates a batch of wal options where each wal options goes to a region.
    /// If skip_wal is true, the wal options will be set to Noop regardless of the provider type.
    pub async fn alloc_batch(&self, num_regions: usize, skip_wal: bool) -> Result<Vec<WalOptions>> {
        if skip_wal {
            return Ok(vec![WalOptions::Noop; num_regions]);
        }
        match self {
            WalProvider::RaftEngine => Ok(vec![WalOptions::RaftEngine; num_regions]),
            WalProvider::Kafka(topic_manager) => {
                if num_regions == 0 {
                    return Ok(vec![]);
                }
                topic_manager.activate().await?;
                let options_batch = topic_manager
                    .select_batch(num_regions)?
                    .into_iter()
                    .map(|topic| WalOptions::Kafka(KafkaWalOptions::new(topic.clone())))
                    .collect();
                Ok(options_batch)
            }
            WalProvider::ObjectStore { prefix } => Ok(vec![
                WalOptions::ObjectStore(
                    ObjectStoreWalOptions::new(prefix.clone())
                );
                num_regions
            ]),
        }
    }

    /// Returns true if it's the remote WAL.
    pub fn is_remote_wal(&self) -> bool {
        matches!(
            &self,
            WalProvider::Kafka(_) | WalProvider::ObjectStore { .. }
        )
    }
}

#[async_trait]
impl LeadershipChangeListener for WalProvider {
    fn name(&self) -> &str {
        "WalProvider"
    }

    async fn on_leader_start(&self) -> Result<()> {
        self.start().await
    }

    async fn on_leader_stop(&self) -> Result<()> {
        Ok(())
    }
}

/// Builds a wal provider based on the given configuration.
pub async fn build_wal_provider(
    config: &MetasrvWalConfig,
    kv_backend: KvBackendRef,
) -> Result<WalProvider> {
    match config {
        MetasrvWalConfig::RaftEngine => Ok(WalProvider::RaftEngine),
        #[cfg(feature = "enterprise")]
        MetasrvWalConfig::ObjectStore(config) => {
            config.validate_prefix().map_err(|reason| {
                InvalidObjectStoreWalPrefixSnafu {
                    prefix: &config.prefix,
                    reason,
                }
                .build()
            })?;
            Ok(WalProvider::ObjectStore {
                prefix: config.prefix.clone(),
            })
        }
        MetasrvWalConfig::Kafka(kafka_config) => {
            let prefix = &kafka_config.kafka_topic.topic_name_prefix;
            ensure!(
                TOPIC_NAME_PATTERN_REGEX.is_match(prefix),
                InvalidTopicNamePrefixSnafu { prefix }
            );
            let topic_creator =
                build_kafka_topic_creator(&kafka_config.connection, &kafka_config.kafka_topic)
                    .await?;
            let topic_pool = KafkaTopicPool::new(kafka_config, kv_backend, topic_creator);
            Ok(WalProvider::Kafka(topic_pool))
        }
    }
}

/// Serializes and inserts WAL options into the region options.
pub fn serialize_wal_options(
    options: &mut HashMap<String, String>,
    region_id: RegionId,
    region_wal_options: &RegionWalOptions,
) -> std::result::Result<(), serde_json::Error> {
    if let Some(wal_options) = region_wal_options.get(&region_id.region_number()) {
        let encoded = serde_json::to_string(wal_options)?;
        options.insert(WAL_OPTIONS_KEY.to_string(), encoded);
    }
    Ok(())
}

/// Extracts the topic from the wal options.
pub fn extract_topic_from_wal_options(
    region_id: RegionId,
    region_options: &RegionWalOptions,
) -> Option<String> {
    region_options
        .get(&region_id.region_number())
        .and_then(|wal_options| match wal_options {
            WalOptions::Kafka(kafka_wal_option) => Some(kafka_wal_option.topic.clone()),
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use common_wal::config::kafka::MetasrvKafkaConfig;
    use common_wal::config::kafka::common::KafkaTopicConfig;
    use common_wal::maybe_skip_kafka_integration_test;
    use common_wal::test_util::get_kafka_endpoints;
    use rskafka::client::partition::OffsetAt;
    use uuid::Uuid;

    use super::*;
    use crate::ddl::utils::map_to_procedure_error;
    use crate::error::Error;
    use crate::kv_backend::memory::MemoryKvBackend;
    use crate::test_util::test_kafka_topic_pool;
    use crate::wal_provider::selector::RoundRobinTopicSelector;

    // Tests that the wal provider could successfully allocate raft-engine wal options.
    #[tokio::test]
    async fn test_provider_with_raft_engine() {
        let kv_backend = Arc::new(MemoryKvBackend::new()) as KvBackendRef;
        let wal_config = MetasrvWalConfig::RaftEngine;
        let provider = build_wal_provider(&wal_config, kv_backend).await.unwrap();
        provider.start().await.unwrap();

        let num_regions = 32;
        let regions = (0..num_regions).collect::<Vec<_>>();
        let got = provider.allocate(&regions, false).await.unwrap();

        let expected = regions
            .into_iter()
            .zip(vec![WalOptions::RaftEngine; num_regions as usize])
            .collect();
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn test_refuse_invalid_topic_name_prefix() {
        let kv_backend = Arc::new(MemoryKvBackend::new()) as KvBackendRef;
        let wal_config = MetasrvWalConfig::Kafka(MetasrvKafkaConfig {
            kafka_topic: KafkaTopicConfig {
                topic_name_prefix: "``````".to_string(),
                ..Default::default()
            },
            ..Default::default()
        });
        let got = build_wal_provider(&wal_config, kv_backend)
            .await
            .unwrap_err();
        assert_matches!(got, Error::InvalidTopicNamePrefix { .. });
    }

    #[tokio::test]
    async fn test_provider_with_kafka_allocate_wal_options() {
        common_telemetry::init_default_ut_logging();
        maybe_skip_kafka_integration_test!();
        let num_topics = 5;
        let mut topic_pool = test_kafka_topic_pool(
            get_kafka_endpoints(),
            num_topics,
            true,
            Some("test_allocator_with_kafka"),
        )
        .await;
        topic_pool.selector = Arc::new(RoundRobinTopicSelector::default());
        let topics = topic_pool.topics.clone();
        // clean up the topics before test
        let topic_creator = topic_pool.topic_creator();
        topic_creator.delete_topics(&topics).await.unwrap();

        // Creates an options provider.
        let provider = WalProvider::Kafka(topic_pool);
        provider.start().await.unwrap();

        let num_regions = 3;
        let regions = (0..num_regions).collect::<Vec<_>>();
        let got = provider.allocate(&regions, false).await.unwrap();

        // Check the allocated wal options contain the expected topics.
        let expected = (0..num_regions)
            .map(|i| {
                let options = WalOptions::Kafka(KafkaWalOptions::new(topics[i as usize].clone()));
                (i, options)
            })
            .collect::<HashMap<_, _>>();
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn test_provider_with_kafka_allocate_after_failed_start() {
        common_telemetry::init_default_ut_logging();
        maybe_skip_kafka_integration_test!();
        let topic_pool = test_kafka_topic_pool(
            get_kafka_endpoints(),
            1,
            false,
            Some(&format!(
                "test_allocate_after_failed_start_{}",
                Uuid::new_v4()
            )),
        )
        .await;
        let topics = topic_pool.topics.clone();
        let provider = WalProvider::Kafka(topic_pool);
        let WalProvider::Kafka(topic_pool) = &provider else {
            unreachable!()
        };

        // The topic doesn't exist, so no region can use it.
        provider.start().await.unwrap_err();
        assert!(provider.allocate(&[], false).await.unwrap().is_empty());
        let err = provider.allocate(&[0], false).await.unwrap_err();
        // The create table procedure retries the allocation.
        assert!(map_to_procedure_error(err).is_retry_later());
        assert!(
            topic_pool
                .topic_manager()
                .list_topics()
                .await
                .unwrap()
                .is_empty()
        );

        // The allocation prepares the topic once it is available.
        topic_pool
            .topic_creator()
            .create_topics(&topics)
            .await
            .unwrap();
        let got = provider.allocate(&[0], false).await.unwrap();
        assert_eq!(remote_wal_topics(&got), vec![topics[0].as_str()]);
        assert_eq!(
            topic_pool.topic_manager().list_topics().await.unwrap(),
            topics
        );
        let end_offset = topic_pool
            .topic_creator()
            .get_partition_client(&topics[0])
            .await
            .get_offset(OffsetAt::Latest)
            .await
            .unwrap();
        assert_eq!(end_offset, 1);

        topic_pool
            .topic_creator()
            .delete_topics(&topics)
            .await
            .unwrap();
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct RegionWalOptionsWrapper {
        #[serde(with = "region_wal_options_serde")]
        region_wal_options: RegionWalOptions,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct OptionalRegionWalOptionsWrapper {
        #[serde(with = "optional_region_wal_options_serde")]
        region_wal_options: Option<RegionWalOptions>,
    }

    #[test]
    fn test_deserialize_legacy_region_wal_options_from_encoded_map() {
        let legacy_region_wal_options = HashMap::from([
            (1, serde_json::to_string(&WalOptions::RaftEngine).unwrap()),
            (
                2,
                serde_json::to_string(&WalOptions::Kafka(KafkaWalOptions::new(
                    "topic_a".to_string(),
                )))
                .unwrap(),
            ),
        ]);
        let legacy_json = serde_json::json!({
            "region_wal_options": legacy_region_wal_options,
        });

        assert_eq!(
            legacy_json.to_string(),
            r#"{"region_wal_options":{"1":"{\"wal.provider\":\"raft_engine\"}","2":"{\"wal.provider\":\"kafka\",\"wal.kafka.topic\":\"topic_a\"}"}}"#
        );

        let decoded: RegionWalOptionsWrapper = serde_json::from_value(legacy_json).unwrap();

        assert_eq!(
            decoded.region_wal_options,
            HashMap::from([
                (1, WalOptions::RaftEngine),
                (
                    2,
                    WalOptions::Kafka(KafkaWalOptions::new("topic_a".to_string())),
                ),
            ])
        );
    }

    #[test]
    fn test_deserialize_structured_region_wal_options() {
        let json = r#"{
            "region_wal_options": {
                "1": {"wal.provider":"raft_engine"},
                "2": {"wal.provider":"noop"}
            }
        }"#;

        let decoded: RegionWalOptionsWrapper = serde_json::from_str(json).unwrap();

        assert_eq!(
            decoded.region_wal_options,
            HashMap::from([(1, WalOptions::RaftEngine), (2, WalOptions::Noop)])
        );
    }

    #[test]
    fn test_serialize_legacy_region_wal_options() {
        let wrapper = RegionWalOptionsWrapper {
            region_wal_options: HashMap::from([(1, WalOptions::RaftEngine)]),
        };

        let encoded = serde_json::to_string(&wrapper).unwrap();

        assert_eq!(
            encoded,
            r#"{"region_wal_options":{"1":"{\"wal.provider\":\"raft_engine\"}"}}"#
        );
    }

    #[test]
    fn test_serialize_optional_region_wal_options() {
        let wrapper = OptionalRegionWalOptionsWrapper {
            region_wal_options: Some(HashMap::from([(1, WalOptions::RaftEngine)])),
        };

        let encoded = serde_json::to_string(&wrapper).unwrap();

        assert_eq!(
            encoded,
            r#"{"region_wal_options":{"1":"{\"wal.provider\":\"raft_engine\"}"}}"#
        );
        assert_eq!(
            serde_json::from_str::<OptionalRegionWalOptionsWrapper>(&encoded).unwrap(),
            wrapper
        );

        let none = OptionalRegionWalOptionsWrapper {
            region_wal_options: None,
        };
        assert_eq!(
            serde_json::to_string(&none).unwrap(),
            r#"{"region_wal_options":null}"#
        );
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_build_object_store_provider() {
        let config =
            MetasrvWalConfig::ObjectStore(common_wal::config::object_store::ObjectStoreWalConfig {
                prefix: "cluster/wal".to_string(),
                // Metasrv only validates the prefix, not writer settings.
                flush_interval: std::time::Duration::ZERO,
                ..Default::default()
            });
        let provider = build_wal_provider(&config, Arc::new(MemoryKvBackend::new()))
            .await
            .unwrap();
        assert!(provider.is_remote_wal());
        let options = provider.allocate(&[1, 2], false).await.unwrap();
        assert_eq!(
            options,
            HashMap::from([
                (
                    1,
                    WalOptions::ObjectStore(ObjectStoreWalOptions::new("cluster/wal".into()))
                ),
                (
                    2,
                    WalOptions::ObjectStore(ObjectStoreWalOptions::new("cluster/wal".into()))
                ),
            ])
        );
        assert!(remote_wal_topics(&options).is_empty());
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_build_object_store_provider_rejects_invalid_prefix() {
        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;
        use common_wal::config::object_store::ObjectStoreWalConfig;

        for prefix in [
            "", "   ", "/wal", "wal/", "wal//a", "wal/../a", ".", "wal/./a",
        ] {
            let config = MetasrvWalConfig::ObjectStore(ObjectStoreWalConfig {
                prefix: prefix.to_string(),
                ..Default::default()
            });
            let error = build_wal_provider(&config, Arc::new(MemoryKvBackend::new()))
                .await
                .unwrap_err();
            assert_eq!(StatusCode::InvalidArguments, error.status_code());
            assert!(
                matches!(error, crate::error::Error::InvalidObjectStoreWalPrefix { prefix: actual, .. } if actual == prefix)
            );
        }
    }

    #[tokio::test]
    async fn test_provider_with_object_store() {
        let provider = WalProvider::ObjectStore {
            prefix: "cluster-a/wal".to_string(),
        };
        provider.start().await.unwrap();

        let regions = (0..4).collect::<Vec<_>>();
        let got = provider.allocate(&regions, false).await.unwrap();
        let expected = regions
            .iter()
            .map(|region| {
                (
                    *region,
                    WalOptions::ObjectStore(ObjectStoreWalOptions::new(
                        "cluster-a/wal".to_string(),
                    )),
                )
            })
            .collect::<HashMap<_, _>>();
        assert_eq!(got, expected);

        let got = provider.allocate(&regions, true).await.unwrap();
        assert!(got.values().all(|options| options == &WalOptions::Noop));
    }

    #[tokio::test]
    async fn test_provider_with_skip_wal() {
        let provider = WalProvider::RaftEngine;
        provider.start().await.unwrap();

        let num_regions = 32;
        let regions = (0..num_regions).collect::<Vec<_>>();
        let got = provider.allocate(&regions, true).await.unwrap();
        assert_eq!(got.len(), num_regions as usize);
        for wal_options in got.values() {
            assert_eq!(wal_options, &WalOptions::Noop);
        }
    }
}
