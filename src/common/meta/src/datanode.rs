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

use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use api::v1::meta::{DatanodeWorkloads, HeartbeatRequest, RequestHeader};
use common_time::{Timestamp, util as time_util};
use lazy_static::lazy_static;
use regex::Regex;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::{RegionRole, RegionStatistic};
use store_api::storage::RegionId;
use table::metadata::TableId;

use crate::error::{self, DeserializeFromJsonSnafu, Result};
use crate::heartbeat::utils::get_datanode_workloads;

const DATANODE_STAT_PREFIX: &str = "__meta_datanode_stat";

pub const REGION_STATISTIC_KEY: &str = "__region_statistic";
/// The private table name for persisted region statistics.
pub const REGION_STATS_HISTORY_TABLE_NAME: &str = "region_statistics_history";

lazy_static! {
    pub(crate) static ref DATANODE_LEASE_KEY_PATTERN: Regex =
        Regex::new("^__meta_datanode_lease-([0-9]+)-([0-9]+)$").unwrap();
    static ref DATANODE_STAT_KEY_PATTERN: Regex =
        Regex::new(&format!("^{DATANODE_STAT_PREFIX}-([0-9]+)-([0-9]+)$")).unwrap();
    static ref INACTIVE_REGION_KEY_PATTERN: Regex =
        Regex::new("^__meta_inactive_region-([0-9]+)-([0-9]+)-([0-9]+)$").unwrap();
}

/// The key of the datanode stat in the storage.
///
/// The format is `__meta_datanode_stat-0-{node_id}`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Stat {
    pub timestamp_millis: i64,
    // The datanode Id.
    pub id: u64,
    // The datanode address.
    pub addr: String,
    /// The read capacity units during this period
    pub rcus: i64,
    /// The write capacity units during this period
    pub wcus: i64,
    /// How many regions on this node
    pub region_num: u64,
    /// The region stats of the datanode.
    pub region_stats: Vec<RegionStat>,
    /// The topic stats of the datanode.
    pub topic_stats: Vec<TopicStat>,
    // The node epoch is used to check whether the node has restarted or redeployed.
    pub node_epoch: u64,
    /// The datanode workloads.
    pub datanode_workloads: DatanodeWorkloads,
    /// The GC statistics of the datanode.
    pub gc_stat: Option<GcStat>,
}

/// The statistics of a region.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegionStat {
    /// The region_id.
    pub id: RegionId,
    /// The read capacity units during this period
    pub rcus: i64,
    /// The write capacity units during this period
    pub wcus: i64,
    /// Approximate disk bytes of this region, including sst, index, manifest and wal
    pub approximate_bytes: u64,
    /// The engine name.
    pub engine: String,
    /// The region role.
    pub role: RegionRole,
    /// The number of rows
    pub num_rows: u64,
    /// The size of the memtable in bytes.
    pub memtable_size: u64,
    /// The size of the manifest in bytes.
    pub manifest_size: u64,
    /// The size of the SST data files in bytes.
    pub sst_size: u64,
    /// The num of the SST data files.
    pub sst_num: u64,
    /// The size of the SST index files in bytes.
    pub index_size: u64,
    /// The manifest infoof the region.
    pub region_manifest: RegionManifestInfo,
    /// The total bytes written of the region since region opened.
    pub written_bytes: u64,
    /// Total ingested data-file bytes since the region opened.
    /// Counts committed flush output and newly ingested region-local Parquet and Narthex sample files.
    ///
    /// Excludes index files, compaction output, and generic file attachments such as repartition. Resets on region reopen.
    /// Accepts the legacy `flushed_parquet_bytes` key; upgrade metasrv before datanodes.
    #[serde(default, alias = "flushed_parquet_bytes")]
    pub ingested_parquet_bytes: u64,
    /// The total query CPU time of the region since region opened.
    ///
    /// Unit: nanoseconds.
    #[serde(default)]
    pub query_cpu_time: u64,
    /// The total scanned bytes of the region since region opened.
    #[serde(default)]
    pub query_scanned_bytes: u64,
    /// The latest entry id of topic used by data.
    /// **Only used by remote WAL prune.**
    pub data_topic_latest_entry_id: u64,
    /// The latest entry id of topic used by metadata.
    /// **Only used by remote WAL prune.**
    /// In mito engine, this is the same as `data_topic_latest_entry_id`.
    pub metadata_topic_latest_entry_id: u64,
    /// The earliest timestamp of the region's current data, if it holds any.
    #[serde(default)]
    pub min_timestamp: Option<Timestamp>,
    /// The latest timestamp of the region's current data, if it holds any.
    #[serde(default)]
    pub max_timestamp: Option<Timestamp>,
    /// Whether the region still has WAL ranges to recover. Omitted from the serialized form
    /// when false.
    #[serde(default, skip_serializing_if = "store_api::is_false")]
    pub has_pending_tails: bool,
    /// Share of the region's sample and series index bytes that already reached the
    /// converged layout, in `[0.0, 1.0]`. Absent before the first progress sample,
    /// from a datanode that predates the field, and from engines that do not report
    /// compaction progress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_progress: Option<datatypes::value::OrderedF64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicStat {
    /// The topic name.
    pub topic: String,
    /// The latest entry id of the topic.
    pub latest_entry_id: u64,
    /// The total size in bytes of records appended to the topic.
    pub record_size: u64,
    /// The total number of records appended to the topic.
    pub record_num: u64,
}

/// Trait for reporting statistics about topics.
pub trait TopicStatsReporter: Send + Sync {
    /// Returns a list of topic statistics that can be reported.
    fn reportable_topics(&mut self) -> Vec<TopicStat>;
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum RegionManifestInfo {
    Mito {
        manifest_version: u64,
        flushed_entry_id: u64,
        /// Number of files removed in the manifest's `removed_files` field.
        file_removed_cnt: u64,
    },
    Metric {
        data_manifest_version: u64,
        data_flushed_entry_id: u64,
        metadata_manifest_version: u64,
        metadata_flushed_entry_id: u64,
    },
}

impl Stat {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.region_stats.is_empty()
    }

    pub fn stat_key(&self) -> DatanodeStatKey {
        DatanodeStatKey { node_id: self.id }
    }

    /// Returns a tuple array containing [RegionId] and [RegionRole].
    pub fn regions(&self) -> Vec<(RegionId, RegionRole)> {
        self.region_stats.iter().map(|s| (s.id, s.role)).collect()
    }

    /// Returns all table ids in the region stats.
    pub fn table_ids(&self) -> HashSet<TableId> {
        self.region_stats.iter().map(|s| s.id.table_id()).collect()
    }

    /// Retains the active region stats and updates the rcus, wcus, and region_num.
    pub fn retain_active_region_stats(&mut self, inactive_region_ids: &HashSet<RegionId>) {
        if inactive_region_ids.is_empty() {
            return;
        }

        self.region_stats
            .retain(|r| !inactive_region_ids.contains(&r.id));
        self.rcus = self.region_stats.iter().map(|s| s.rcus).sum();
        self.wcus = self.region_stats.iter().map(|s| s.wcus).sum();
        self.region_num = self.region_stats.len() as u64;
    }

    pub fn memory_size(&self) -> usize {
        // timestamp_millis, rcus, wcus
        std::mem::size_of::<i64>() * 3 +
        // id, region_num, node_epoch
        std::mem::size_of::<u64>() * 3 +
        // addr
        std::mem::size_of::<String>() + self.addr.capacity() +
        // region_stats
        self.region_stats.iter().map(|s| s.memory_size()).sum::<usize>()
    }
}

impl RegionStat {
    pub fn memory_size(&self) -> usize {
        // role
        std::mem::size_of::<RegionRole>() +
        // id
        std::mem::size_of::<RegionId>() +
        // rcus, wcus, approximate_bytes, num_rows
        std::mem::size_of::<i64>() * 4 +
        // memtable_size, manifest_size, sst_size, sst_num, index_size
        std::mem::size_of::<u64>() * 5 +
        // compaction_progress
        std::mem::size_of::<Option<datatypes::value::OrderedF64>>() +
        // engine
        std::mem::size_of::<String>() + self.engine.capacity() +
        // region_manifest
        self.region_manifest.memory_size()
    }
}

impl RegionManifestInfo {
    pub fn memory_size(&self) -> usize {
        match self {
            RegionManifestInfo::Mito { .. } => std::mem::size_of::<u64>() * 2,
            RegionManifestInfo::Metric { .. } => std::mem::size_of::<u64>() * 4,
        }
    }
}

impl TryFrom<&HeartbeatRequest> for Stat {
    type Error = Option<RequestHeader>;

    fn try_from(value: &HeartbeatRequest) -> std::result::Result<Self, Self::Error> {
        let HeartbeatRequest {
            header,
            peer,
            region_stats,
            node_epoch,
            node_workloads,
            topic_stats,
            extensions,
            ..
        } = value;

        match (header, peer) {
            (Some(header), Some(peer)) => {
                let region_stats = region_stats
                    .iter()
                    .map(RegionStat::from)
                    .collect::<Vec<_>>();
                let topic_stats = topic_stats.iter().map(TopicStat::from).collect::<Vec<_>>();

                let datanode_workloads = get_datanode_workloads(node_workloads.as_ref());

                let gc_stat = GcStat::from_extensions(extensions).map_err(|err| {
                    common_telemetry::error!(
                        "Failed to deserialize GcStat from extensions: {}",
                        err
                    );
                    header.clone()
                })?;
                Ok(Self {
                    timestamp_millis: time_util::current_time_millis(),
                    // datanode id
                    id: peer.id,
                    // datanode address
                    addr: peer.addr.clone(),
                    rcus: region_stats.iter().map(|s| s.rcus).sum(),
                    wcus: region_stats.iter().map(|s| s.wcus).sum(),
                    region_num: region_stats.len() as u64,
                    region_stats,
                    topic_stats,
                    node_epoch: *node_epoch,
                    datanode_workloads,
                    gc_stat,
                })
            }
            (header, _) => Err(header.clone()),
        }
    }
}

impl From<store_api::region_engine::RegionManifestInfo> for RegionManifestInfo {
    fn from(value: store_api::region_engine::RegionManifestInfo) -> Self {
        match value {
            store_api::region_engine::RegionManifestInfo::Mito {
                manifest_version,
                flushed_entry_id,
                file_removed_cnt,
            } => RegionManifestInfo::Mito {
                manifest_version,
                flushed_entry_id,
                file_removed_cnt,
            },
            store_api::region_engine::RegionManifestInfo::Metric {
                data_manifest_version,
                data_flushed_entry_id,
                metadata_manifest_version,
                metadata_flushed_entry_id,
            } => RegionManifestInfo::Metric {
                data_manifest_version,
                data_flushed_entry_id,
                metadata_manifest_version,
                metadata_flushed_entry_id,
            },
        }
    }
}

impl From<&api::v1::meta::RegionStat> for RegionStat {
    fn from(value: &api::v1::meta::RegionStat) -> Self {
        let region_stat = value
            .extensions
            .get(REGION_STATISTIC_KEY)
            .and_then(|value| RegionStatistic::deserialize_from_slice(value))
            .unwrap_or_default();

        Self {
            id: RegionId::from_u64(value.region_id),
            rcus: value.rcus,
            wcus: value.wcus,
            approximate_bytes: value.approximate_bytes as u64,
            engine: value.engine.clone(),
            role: RegionRole::from(value.role()),
            num_rows: region_stat.num_rows,
            memtable_size: region_stat.memtable_size,
            manifest_size: region_stat.manifest_size,
            sst_size: region_stat.sst_size,
            sst_num: region_stat.sst_num,
            index_size: region_stat.index_size,
            region_manifest: region_stat.manifest.into(),
            written_bytes: region_stat.written_bytes,
            ingested_parquet_bytes: region_stat.ingested_parquet_bytes,
            query_cpu_time: region_stat.query_cpu_time,
            query_scanned_bytes: region_stat.query_scanned_bytes,
            data_topic_latest_entry_id: region_stat.data_topic_latest_entry_id,
            metadata_topic_latest_entry_id: region_stat.metadata_topic_latest_entry_id,
            min_timestamp: region_stat.min_timestamp,
            max_timestamp: region_stat.max_timestamp,
            has_pending_tails: region_stat.has_pending_tails,
            compaction_progress: region_stat.compaction_progress.map(Into::into),
        }
    }
}

impl From<&api::v1::meta::TopicStat> for TopicStat {
    fn from(value: &api::v1::meta::TopicStat) -> Self {
        Self {
            topic: value.topic_name.clone(),
            latest_entry_id: value.latest_entry_id,
            record_size: value.record_size,
            record_num: value.record_num,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GcStat {
    /// Number of GC tasks currently running on the datanode.
    pub running_gc_tasks: u32,
    /// The maximum number of concurrent GC tasks the datanode can handle.
    pub gc_concurrency: u32,
}

impl GcStat {
    pub const GC_STAT_KEY: &str = "__gc_stat";

    pub fn new(running_gc_tasks: u32, gc_concurrency: u32) -> Self {
        Self {
            running_gc_tasks,
            gc_concurrency,
        }
    }

    pub fn into_extensions(&self, extensions: &mut std::collections::HashMap<String, Vec<u8>>) {
        let bytes = serde_json::to_vec(self).unwrap_or_default();
        extensions.insert(Self::GC_STAT_KEY.to_string(), bytes);
    }

    pub fn from_extensions(
        extensions: &std::collections::HashMap<String, Vec<u8>>,
    ) -> Result<Option<Self>> {
        extensions
            .get(Self::GC_STAT_KEY)
            .map(|bytes| {
                serde_json::from_slice(bytes).with_context(|_| DeserializeFromJsonSnafu {
                    input: String::from_utf8_lossy(bytes).to_string(),
                })
            })
            .transpose()
    }
}

/// Environment variables reported by a node in heartbeat messages.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EnvVars {
    pub vars: HashMap<String, String>,
}

impl EnvVars {
    pub const ENV_VARS_KEY: &str = "__env_vars";

    pub fn new(vars: HashMap<String, String>) -> Self {
        Self { vars }
    }

    /// Read the configured env var keys from the environment and build an EnvVars.
    pub fn from_config(keys: &[String]) -> Self {
        let vars = keys
            .iter()
            .filter_map(|key| std::env::var(key).ok().map(|value| (key.clone(), value)))
            .collect();
        Self { vars }
    }

    pub fn into_extensions(&self, extensions: &mut HashMap<String, Vec<u8>>) {
        if self.vars.is_empty() {
            return;
        }
        let bytes = serde_json::to_vec(self).unwrap_or_default();
        extensions.insert(Self::ENV_VARS_KEY.to_string(), bytes);
    }

    pub fn from_extensions(extensions: &HashMap<String, Vec<u8>>) -> Result<Option<Self>> {
        extensions
            .get(Self::ENV_VARS_KEY)
            .map(|bytes| {
                serde_json::from_slice(bytes).with_context(|_| DeserializeFromJsonSnafu {
                    input: String::from_utf8_lossy(bytes).to_string(),
                })
            })
            .transpose()
    }
}

/// The key of the datanode stat in the memory store.
///
/// The format is `__meta_datanode_stat-0-{node_id}`.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub struct DatanodeStatKey {
    pub node_id: u64,
}

impl DatanodeStatKey {
    /// The key prefix.
    pub fn prefix_key() -> Vec<u8> {
        // todo(hl): remove cluster id in prefix
        format!("{DATANODE_STAT_PREFIX}-0-").into_bytes()
    }
}

impl From<DatanodeStatKey> for Vec<u8> {
    fn from(value: DatanodeStatKey) -> Self {
        // todo(hl): remove cluster id in prefix
        format!("{}-0-{}", DATANODE_STAT_PREFIX, value.node_id).into_bytes()
    }
}

impl FromStr for DatanodeStatKey {
    type Err = error::Error;

    fn from_str(key: &str) -> Result<Self> {
        let caps = DATANODE_STAT_KEY_PATTERN
            .captures(key)
            .context(error::InvalidStatKeySnafu { key })?;

        ensure!(caps.len() == 3, error::InvalidStatKeySnafu { key });
        let node_id = caps[2].to_string();
        let node_id: u64 = node_id.parse().context(error::ParseNumSnafu {
            err_msg: format!("invalid node_id: {node_id}"),
        })?;

        Ok(Self { node_id })
    }
}

impl TryFrom<Vec<u8>> for DatanodeStatKey {
    type Error = error::Error;

    fn try_from(bytes: Vec<u8>) -> Result<Self> {
        String::from_utf8(bytes)
            .context(error::FromUtf8Snafu {
                name: "DatanodeStatKey",
            })
            .map(|x| x.parse())?
    }
}

/// The value of the datanode stat in the memory store.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DatanodeStatValue {
    pub stats: Vec<Stat>,
}

impl DatanodeStatValue {
    /// Get the latest number of regions.
    pub fn region_num(&self) -> Option<u64> {
        self.stats.last().map(|x| x.region_num)
    }

    /// Get the latest node addr.
    pub fn node_addr(&self) -> Option<String> {
        self.stats.last().map(|x| x.addr.clone())
    }
}

impl TryFrom<DatanodeStatValue> for Vec<u8> {
    type Error = error::Error;

    fn try_from(stats: DatanodeStatValue) -> Result<Self> {
        Ok(serde_json::to_string(&stats)
            .context(error::SerializeToJsonSnafu {
                input: format!("{stats:?}"),
            })?
            .into_bytes())
    }
}

impl FromStr for DatanodeStatValue {
    type Err = error::Error;

    fn from_str(value: &str) -> Result<Self> {
        serde_json::from_str(value).context(error::DeserializeFromJsonSnafu { input: value })
    }
}

impl TryFrom<Vec<u8>> for DatanodeStatValue {
    type Error = error::Error;

    fn try_from(value: Vec<u8>) -> Result<Self> {
        String::from_utf8(value)
            .context(error::FromUtf8Snafu {
                name: "DatanodeStatValue",
            })
            .map(|x| x.parse())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stat_key() {
        let stat = Stat {
            id: 101,
            region_num: 10,
            ..Default::default()
        };

        let stat_key = stat.stat_key();

        assert_eq!(101, stat_key.node_id);
    }

    #[test]
    fn test_stat_val_round_trip() {
        let stat = Stat {
            id: 101,
            region_num: 100,
            ..Default::default()
        };

        let stat_val = DatanodeStatValue { stats: vec![stat] };

        let bytes: Vec<u8> = stat_val.try_into().unwrap();
        let stat_val: DatanodeStatValue = bytes.try_into().unwrap();
        let stats = stat_val.stats;

        assert_eq!(1, stats.len());

        let stat = stats.first().unwrap();
        assert_eq!(101, stat.id);
        assert_eq!(100, stat.region_num);
    }

    #[test]
    fn test_stat_val_deserializes_without_optional_counters() {
        let stat = Stat {
            region_stats: vec![RegionStat {
                id: RegionId::new(1024, 1),
                rcus: 0,
                wcus: 0,
                approximate_bytes: 0,
                engine: "mito".to_string(),
                role: RegionRole::Leader,
                num_rows: 0,
                memtable_size: 0,
                manifest_size: 0,
                sst_size: 0,
                sst_num: 0,
                index_size: 0,
                region_manifest: RegionManifestInfo::Mito {
                    manifest_version: 0,
                    flushed_entry_id: 0,
                    file_removed_cnt: 0,
                },
                written_bytes: 0,
                ingested_parquet_bytes: 4096,
                query_cpu_time: 10,
                query_scanned_bytes: 20,
                data_topic_latest_entry_id: 0,
                metadata_topic_latest_entry_id: 0,
                min_timestamp: None,
                max_timestamp: None,
                has_pending_tails: false,
                compaction_progress: None,
            }],
            ..Default::default()
        };
        let stat_val = DatanodeStatValue { stats: vec![stat] };
        let mut value = serde_json::to_value(stat_val).unwrap();
        let region_stat = value[0]["region_stats"][0].as_object_mut().unwrap();
        region_stat.remove("ingested_parquet_bytes");
        region_stat.remove("query_cpu_time");
        region_stat.remove("query_scanned_bytes");

        let stat_val: DatanodeStatValue = serde_json::from_value(value).unwrap();
        let region_stat = &stat_val.stats[0].region_stats[0];

        assert_eq!(region_stat.ingested_parquet_bytes, 0);
        assert_eq!(region_stat.query_cpu_time, 0);
        assert_eq!(region_stat.query_scanned_bytes, 0);
    }

    #[test]
    fn test_get_addr_from_stat_val() {
        let empty = DatanodeStatValue { stats: vec![] };
        let addr = empty.node_addr();
        assert!(addr.is_none());

        let stat_val = DatanodeStatValue {
            stats: vec![
                Stat {
                    addr: "1".to_string(),
                    ..Default::default()
                },
                Stat {
                    addr: "2".to_string(),
                    ..Default::default()
                },
                Stat {
                    addr: "3".to_string(),
                    ..Default::default()
                },
            ],
        };
        let addr = stat_val.node_addr().unwrap();
        assert_eq!("3", addr);
    }

    #[test]
    fn test_get_region_num_from_stat_val() {
        let empty = DatanodeStatValue { stats: vec![] };
        let region_num = empty.region_num();
        assert!(region_num.is_none());

        let wrong = DatanodeStatValue {
            stats: vec![Stat {
                region_num: 0,
                ..Default::default()
            }],
        };
        let right = wrong.region_num();
        assert_eq!(Some(0), right);

        let stat_val = DatanodeStatValue {
            stats: vec![
                Stat {
                    region_num: 1,
                    ..Default::default()
                },
                Stat {
                    region_num: 0,
                    ..Default::default()
                },
                Stat {
                    region_num: 2,
                    ..Default::default()
                },
            ],
        };
        let region_num = stat_val.region_num().unwrap();
        assert_eq!(2, region_num);
    }

    #[test]
    fn test_region_stat_from_heartbeat_preserves_staging_leader_role() {
        let request = HeartbeatRequest {
            header: Some(RequestHeader::default()),
            peer: Some(api::v1::meta::Peer {
                id: 1,
                addr: "127.0.0.1:3001".to_string(),
            }),
            region_stats: vec![api::v1::meta::RegionStat {
                region_id: RegionId::new(1024, 1).as_u64(),
                engine: "mito".to_string(),
                role: api::v1::meta::RegionRole::StagingLeader.into(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let stat = Stat::try_from(&request).unwrap();

        assert_eq!(stat.region_stats.len(), 1);
        assert_eq!(stat.region_stats[0].role, RegionRole::StagingLeader);
    }

    #[test]
    fn test_ingested_parquet_bytes_from_heartbeat() {
        for bytes in [0, 4096, u64::MAX] {
            let statistic = RegionStatistic {
                ingested_parquet_bytes: bytes,
                ..Default::default()
            };
            let mut region = api::v1::meta::RegionStat::default();
            region.extensions.insert(
                REGION_STATISTIC_KEY.to_string(),
                serde_json::to_vec(&statistic).unwrap(),
            );
            let request = HeartbeatRequest {
                header: Some(RequestHeader::default()),
                peer: Some(api::v1::meta::Peer {
                    id: 1,
                    addr: "127.0.0.1:3001".to_string(),
                }),
                region_stats: vec![region.clone()],
                ..Default::default()
            };
            let stat = Stat::try_from(&request).unwrap();
            let stat = &stat.region_stats[0];
            assert_eq!(stat.ingested_parquet_bytes, bytes);
            let encoded = serde_json::to_vec(stat).unwrap();
            let wire: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(wire["ingested_parquet_bytes"], bytes);
            assert!(wire.get("flushed_parquet_bytes").is_none());
            let mut old_wire = wire.clone();
            old_wire
                .as_object_mut()
                .unwrap()
                .remove("ingested_parquet_bytes");
            old_wire["flushed_parquet_bytes"] = bytes.into();
            assert_eq!(
                &serde_json::from_value::<RegionStat>(old_wire).unwrap(),
                stat
            );
            let decoded: RegionStat = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(&decoded, stat);

            let mut legacy = serde_json::to_value(&statistic).unwrap();
            legacy
                .as_object_mut()
                .unwrap()
                .remove("ingested_parquet_bytes");
            legacy["flushed_parquet_bytes"] = bytes.into();
            region.extensions.insert(
                REGION_STATISTIC_KEY.to_string(),
                serde_json::to_vec(&legacy).unwrap(),
            );
            assert_eq!(RegionStat::from(&region).ingested_parquet_bytes, bytes);
            legacy
                .as_object_mut()
                .unwrap()
                .remove("flushed_parquet_bytes");
            region.extensions.insert(
                REGION_STATISTIC_KEY.to_string(),
                serde_json::to_vec(&legacy).unwrap(),
            );
            assert_eq!(RegionStat::from(&region).ingested_parquet_bytes, 0);
        }
        assert_eq!(
            RegionStat::from(&api::v1::meta::RegionStat::default()).ingested_parquet_bytes,
            0
        );
    }

    #[test]
    fn test_has_pending_tails_wire() {
        // Frozen encodings of a release without the field.
        let legacy_statistic: &[u8] = include_bytes!(
            "../../../../tests/compatibility/wire/region_statistic_pending_tails/legacy_region_statistic.json"
        );
        let legacy_stat: &[u8] = include_bytes!(
            "../../../../tests/compatibility/wire/region_statistic_pending_tails/legacy_region_stat.json"
        );
        let statistic: RegionStatistic = serde_json::from_slice(legacy_statistic).unwrap();
        assert!(!statistic.has_pending_tails);
        // A false flag is not written, so the encoding stays as it was.
        assert_eq!(serde_json::to_vec(&statistic).unwrap(), legacy_statistic);
        let stat: RegionStat = serde_json::from_slice(legacy_stat).unwrap();
        assert!(!stat.has_pending_tails);
        assert_eq!(serde_json::to_vec(&stat).unwrap(), legacy_stat);

        // A true flag is written under this key, which readers that support the flag decode;
        // older readers ignore it.
        let statistic = RegionStatistic {
            has_pending_tails: true,
            ..statistic
        };
        let encoded = serde_json::to_value(&statistic).unwrap();
        assert_eq!(encoded["has_pending_tails"], serde_json::Value::Bool(true));
        let encoded = serde_json::to_value(RegionStat {
            has_pending_tails: true,
            ..stat
        })
        .unwrap();
        assert_eq!(encoded["has_pending_tails"], serde_json::Value::Bool(true));

        // A true flag travels from the heartbeat extension to the stored statistic.
        let mut region = api::v1::meta::RegionStat::default();
        region.extensions.insert(
            REGION_STATISTIC_KEY.to_string(),
            serde_json::to_vec(&statistic).unwrap(),
        );
        let stat = RegionStat::from(&region);
        assert!(stat.has_pending_tails);
        let stored: RegionStat =
            serde_json::from_slice(&serde_json::to_vec(&stat).unwrap()).unwrap();
        assert_eq!(stored, stat);
    }

    #[test]
    fn test_compaction_progress_wire() {
        // A statistic written before the field existed decodes as unknown and
        // keeps its exact encoding.
        let legacy_statistic: &[u8] = include_bytes!(
            "../../../../tests/compatibility/wire/region_statistic_pending_tails/legacy_region_statistic.json"
        );
        let legacy_stat: &[u8] = include_bytes!(
            "../../../../tests/compatibility/wire/region_statistic_pending_tails/legacy_region_stat.json"
        );
        let statistic: RegionStatistic = serde_json::from_slice(legacy_statistic).unwrap();
        assert_eq!(None, statistic.compaction_progress);
        assert_eq!(serde_json::to_vec(&statistic).unwrap(), legacy_statistic);
        let stat: RegionStat = serde_json::from_slice(legacy_stat).unwrap();
        assert_eq!(None, stat.compaction_progress);
        assert_eq!(serde_json::to_vec(&stat).unwrap(), legacy_stat);

        // A known value, including zero and one, survives the heartbeat
        // extension and the stored statistic.
        for progress in [0.0_f64, 0.375, 1.0] {
            let mut statistic =
                serde_json::from_slice::<RegionStatistic>(legacy_statistic).unwrap();
            statistic.compaction_progress = Some(progress);
            let mut region = api::v1::meta::RegionStat::default();
            region.extensions.insert(
                REGION_STATISTIC_KEY.to_string(),
                serde_json::to_vec(&statistic).unwrap(),
            );
            let stat = RegionStat::from(&region);
            assert_eq!(
                Some(datatypes::value::OrderedF64::from(progress)),
                stat.compaction_progress
            );
            let stored: RegionStat =
                serde_json::from_slice(&serde_json::to_vec(&stat).unwrap()).unwrap();
            assert_eq!(stat, stored);
        }
    }

    #[test]
    fn test_env_vars_round_trip() {
        let mut vars = HashMap::new();
        vars.insert("AZ".to_string(), "us-east-1a".to_string());
        vars.insert("REGION".to_string(), "us-east-1".to_string());
        let env_vars = EnvVars::new(vars);

        let mut extensions = HashMap::new();
        env_vars.into_extensions(&mut extensions);

        let extracted = EnvVars::from_extensions(&extensions).unwrap().unwrap();
        assert_eq!(extracted.vars.get("AZ").unwrap(), "us-east-1a");
        assert_eq!(extracted.vars.get("REGION").unwrap(), "us-east-1");
    }

    #[test]
    fn test_env_vars_empty_not_written() {
        let env_vars = EnvVars::default();
        let mut extensions = HashMap::new();
        env_vars.into_extensions(&mut extensions);
        assert!(extensions.is_empty());
    }

    #[test]
    fn test_env_vars_from_extensions_missing() {
        let extensions = HashMap::new();
        let result = EnvVars::from_extensions(&extensions).unwrap();
        assert!(result.is_none());
    }
}
