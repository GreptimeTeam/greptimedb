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

use std::time::Duration;

use common_time::util::DefaultSystemTimer;
use meta_srv::discovery::node_info::NodeInfoAccessor;
use meta_srv::discovery::utils::alive_datanode_infos;

/// Waits until metasrv reports the expected datanode count. The timeout includes discovery queries.
pub async fn wait_for_datanode_registration(
    discovery: &impl NodeInfoAccessor,
    expected: usize,
    timeout: Duration,
) {
    let mut last_ids = None;
    let result = tokio::time::timeout(timeout, async {
        loop {
            let nodes = alive_datanode_infos(
                &DefaultSystemTimer,
                discovery,
                Duration::from_secs(u64::MAX),
                None,
            )
            .await
            .unwrap_or_else(|err| {
                panic!("Failed to query metasrv while waiting for {expected} datanodes to register: {err}")
            });
            if nodes.len() == expected {
                return;
            }
            last_ids = Some(nodes.into_iter().map(|node| node.peer.id).collect::<Vec<_>>());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    if result.is_err() {
        let observation = match last_ids {
            Some(mut ids) => {
                ids.sort_unstable();
                format!("Last observed {} datanodes (IDs: {ids:?}).", ids.len())
            }
            None => "No discovery query completed.".to_string(),
        };
        panic!(
            "Timed out after {timeout:?} waiting for {expected} datanodes to register with metasrv. {observation}"
        );
    }
}

#[cfg(test)]
mod tests {
    use common_meta::cluster::NodeInfo;
    use meta_srv::discovery::node_info::NodeInfoType;
    use meta_srv::error::{Result, UnexpectedSnafu};

    use super::*;

    enum Discovery {
        Empty,
        Slow,
        Failed,
    }

    #[async_trait::async_trait]
    impl NodeInfoAccessor for Discovery {
        async fn node_infos(&self, _: NodeInfoType) -> Result<Vec<(u64, NodeInfo)>> {
            match self {
                Self::Empty => Ok(Vec::new()),
                Self::Slow => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    Ok(Vec::new())
                }
                Self::Failed => UnexpectedSnafu {
                    violated: "discovery failed",
                }
                .fail(),
            }
        }
    }

    #[tokio::test]
    #[should_panic(
        expected = "Timed out after 20ms waiting for 2 datanodes to register with metasrv. Last observed 0 datanodes (IDs: [])."
    )]
    async fn test_registration_timeout_reports_last_observation() {
        wait_for_datanode_registration(&Discovery::Empty, 2, Duration::from_millis(20)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_registration_allows_slow_query_within_timeout() {
        wait_for_datanode_registration(&Discovery::Slow, 0, Duration::from_secs(2)).await;
    }

    #[tokio::test(start_paused = true)]
    #[should_panic(expected = "No discovery query completed.")]
    async fn test_registration_timeout_includes_pending_query() {
        wait_for_datanode_registration(&Discovery::Slow, 0, Duration::from_millis(20)).await;
    }

    #[tokio::test]
    #[should_panic(
        expected = "Failed to query metasrv while waiting for 2 datanodes to register: Unexpected, violated: discovery failed"
    )]
    async fn test_registration_reports_query_error() {
        wait_for_datanode_registration(&Discovery::Failed, 2, Duration::from_secs(10)).await;
    }
}
