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

use std::sync::Arc;

use catalog::information_schema::{DatanodeInspectRequest, InformationExtension};
use client::SendableRecordBatchStream;
use client::api::v1::meta::RegionRole;
use common_error::ext::BoxedError;
use common_meta::cluster::{NodeInfo, NodeStatus};
use common_meta::datanode::RegionStat;
use common_meta::key::flow::flow_state::FlowStat;
use common_meta::peer::Peer;
use common_procedure::{ProcedureInfo, ProcedureManagerRef};
use common_query::request::QueryRequest;
use common_stat::{ResourceStatImpl, ResourceStatRef};
use datanode::region_server::RegionServer;
use flow::FlownodeEngineRef;
use snafu::ResultExt;
use store_api::storage::RegionId;
use tokio::sync::RwLock;

/// Provides information schema data from the local standalone instance.
pub struct StandaloneInformationExtension {
    region_server: RegionServer,
    procedure_manager: ProcedureManagerRef,
    start_time_ms: u64,
    flow_engine: RwLock<Option<FlownodeEngineRef>>,
    resource_stat: ResourceStatRef,
}

impl StandaloneInformationExtension {
    /// Creates the extension before the local flow engine is available.
    pub fn new(region_server: RegionServer, procedure_manager: ProcedureManagerRef) -> Self {
        let mut resource_stat = ResourceStatImpl::default();
        resource_stat.start_collect_cpu_usage();
        Self {
            region_server,
            procedure_manager,
            start_time_ms: common_time::util::current_time_millis() as u64,
            flow_engine: RwLock::new(None),
            resource_stat: Arc::new(resource_stat),
        }
    }

    /// Set the flow engine for the standalone instance.
    pub async fn set_flow_engine(&self, flow_engine: FlownodeEngineRef) {
        let mut guard = self.flow_engine.write().await;
        *guard = Some(flow_engine);
    }
}

#[async_trait::async_trait]
impl InformationExtension for StandaloneInformationExtension {
    type Error = catalog::error::Error;

    async fn nodes(&self) -> std::result::Result<Vec<NodeInfo>, Self::Error> {
        let build_info = common_version::build_info();
        let node_info = NodeInfo {
            // For the standalone:
            // - id always 0
            // - empty string for peer_addr
            peer: Peer {
                id: 0,
                addr: "".to_string(),
            },
            last_activity_ts: -1,
            status: NodeStatus::Standalone,
            version: build_info.version.to_string(),
            git_commit: build_info.commit_short.to_string(),
            // Use `self.start_time_ms` instead.
            // It's not precise but enough.
            start_time_ms: self.start_time_ms,
            total_cpu_millicores: self.resource_stat.get_total_cpu_millicores(),
            total_memory_bytes: self.resource_stat.get_total_memory_bytes(),
            cpu_usage_millicores: self.resource_stat.get_cpu_usage_millicores(),
            memory_usage_bytes: self.resource_stat.get_memory_usage_bytes(),
            hostname: hostname::get()
                .unwrap_or_default()
                .to_string_lossy()
                .to_string(),
            env_vars: Default::default(),
            schedulable: None,
        };
        Ok(vec![node_info])
    }

    async fn procedures(&self) -> std::result::Result<Vec<(String, ProcedureInfo)>, Self::Error> {
        self.procedure_manager
            .list_procedures()
            .await
            .map_err(BoxedError::new)
            .map(|procedures| {
                procedures
                    .into_iter()
                    .map(|procedure| {
                        let status = procedure.state.as_str_name().to_string();
                        (status, procedure)
                    })
                    .collect::<Vec<_>>()
            })
            .context(catalog::error::ListProceduresSnafu)
    }

    async fn region_stats(&self) -> std::result::Result<Vec<RegionStat>, Self::Error> {
        let stats = self
            .region_server
            .reportable_regions()
            .into_iter()
            .map(|stat| {
                let region_stat = self
                    .region_server
                    .region_statistic(stat.region_id)
                    .unwrap_or_default();
                RegionStat {
                    id: stat.region_id,
                    rcus: 0,
                    wcus: 0,
                    approximate_bytes: region_stat.estimated_disk_size(),
                    engine: stat.engine,
                    role: RegionRole::from(stat.role).into(),
                    num_rows: region_stat.num_rows,
                    memtable_size: region_stat.memtable_size,
                    manifest_size: region_stat.manifest_size,
                    sst_size: region_stat.sst_size,
                    sst_num: region_stat.sst_num,
                    index_size: region_stat.index_size,
                    region_manifest: region_stat.manifest.into(),
                    data_topic_latest_entry_id: region_stat.data_topic_latest_entry_id,
                    metadata_topic_latest_entry_id: region_stat.metadata_topic_latest_entry_id,
                    written_bytes: region_stat.written_bytes,
                    ingested_parquet_bytes: region_stat.ingested_parquet_bytes,
                    query_cpu_time: region_stat.query_cpu_time,
                    query_scanned_bytes: region_stat.query_scanned_bytes,
                    min_timestamp: region_stat.min_timestamp,
                    max_timestamp: region_stat.max_timestamp,
                    has_pending_tails: region_stat.has_pending_tails,
                    compaction_progress: region_stat.compaction_progress.map(Into::into),
                }
            })
            .collect::<Vec<_>>();
        Ok(stats)
    }

    async fn flow_stats(&self) -> std::result::Result<Option<FlowStat>, Self::Error> {
        let flow_engine = self.flow_engine.read().await;
        let Some(engine) = flow_engine.as_ref() else {
            return Ok(None);
        };
        Ok(Some(engine.gen_state_report().await))
    }

    async fn inspect_datanode(
        &self,
        request: DatanodeInspectRequest,
    ) -> std::result::Result<SendableRecordBatchStream, Self::Error> {
        let req = QueryRequest {
            plan: request
                .build_plan()
                .context(catalog::error::DatafusionSnafu)?,
            region_id: RegionId::default(),
            header: None,
            prepared_plan: None,
        };

        self.region_server
            .handle_read(req)
            .await
            .map_err(BoxedError::new)
            .context(catalog::error::InternalSnafu)
    }
}

#[cfg(test)]
mod tests {
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::state_store::KvStateStore;
    use common_procedure::local::LocalManager;
    use datanode::tests::mock_region_server;

    use super::*;

    #[tokio::test]
    async fn test_flow_stats_before_flow_engine_is_set() {
        let store = Arc::new(KvStateStore::new(Arc::new(MemoryKvBackend::new())));
        let manager = LocalManager::new(Default::default(), store.clone(), store, None, None);
        let extension =
            StandaloneInformationExtension::new(mock_region_server(), Arc::new(manager));

        assert!(extension.flow_stats().await.unwrap().is_none());
    }
}
