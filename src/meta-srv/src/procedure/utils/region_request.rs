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

use std::collections::HashMap;
use std::time::Duration;

use api::v1::meta::MailboxMessage;
use common_meta::instruction::{
    CloseRegion, Instruction, InstructionReply, OpenRegion, OpenRegionReason, SimpleReply,
};
use common_meta::key::datanode_table::RegionInfo;
use common_meta::peer::Peer;
use common_meta::{DatanodeId, RegionIdent};
use common_telemetry::info;
use common_telemetry::tracing_context::TracingContext;
use store_api::region_request::RegionRequirements;
use store_api::storage::RegionId;
use tokio::time::Instant;

use crate::error::{self, Result};
use crate::handler::HeartbeatMailbox;
use crate::procedure::utils;
use crate::service::mailbox::{Channel, MailboxRef};

/// A serialized region request for one datanode.
pub struct RegionRequest<'a> {
    kind: RequestKind<'a>,
    channel: Channel,
    message: MailboxMessage,
}

impl<'a> RegionRequest<'a> {
    /// Serializes the batch before the pause step consumes it.
    pub(crate) fn open_candidate(
        server_addr: &str,
        peer: &Peer,
        ids: &'a [RegionId],
        regions: Vec<OpenRegion>,
    ) -> Result<(Self, Vec<OpenRegion>)> {
        let instruction = Instruction::OpenRegions(regions);
        let request = Self::new(
            server_addr,
            peer,
            RequestKind::OpenCandidate(ids),
            &instruction,
            Some(TracingContext::from_current_span()),
        )?;
        Ok((request, instruction.into_open_regions().unwrap_or_default()))
    }

    /// Builds a request to open a follower without replaying the WAL.
    #[cfg(feature = "enterprise")]
    pub fn open_follower(
        server_addr: &str,
        peer: &Peer,
        id: RegionId,
        info: &RegionInfo,
    ) -> Result<Self> {
        let region = open_region(peer.id, id, info, OpenRegionReason::RegionFollower);
        Self::new(
            server_addr,
            peer,
            RequestKind::OpenFollower(id),
            &Instruction::OpenRegions(vec![region]),
            None,
        )
    }

    /// Builds a request to close a follower with its persisted engine name.
    #[cfg(feature = "enterprise")]
    pub fn close_follower(
        server_addr: &str,
        peer: &Peer,
        id: RegionId,
        info: &RegionInfo,
    ) -> Result<Self> {
        Self::new(
            server_addr,
            peer,
            RequestKind::CloseFollower(id),
            &Instruction::CloseRegions(vec![CloseRegion {
                region_ident: ident(peer.id, id, info.engine.clone()),
                owner_term: None,
            }]),
            None,
        )
    }

    /// Builds a close request for the former leader after migration.
    pub(crate) fn close_downgraded(
        server_addr: &str,
        peer: &Peer,
        ids: &'a [RegionId],
        owner_terms: &HashMap<RegionId, u64>,
    ) -> Result<Self> {
        // The datanode only uses the region id for close.
        let regions = ids
            .iter()
            .map(|&id| CloseRegion {
                region_ident: ident(peer.id, id, String::new()),
                owner_term: owner_terms.get(&id).copied(),
            })
            .collect();
        Self::new(
            server_addr,
            peer,
            RequestKind::CloseDowngraded(ids),
            &Instruction::CloseRegions(regions),
            Some(TracingContext::from_current_span()),
        )
    }

    /// Sends the request and checks that the reply matches the operation.
    pub async fn send(self, mailbox: &MailboxRef, timeout: Duration) -> Result<SimpleReply> {
        let start = Instant::now();
        let receiver = mailbox.send(&self.channel, self.message, timeout).await?;
        let msg = receiver.await?;
        let reply = HeartbeatMailbox::json_reply(&msg)?;
        let elapsed = start.elapsed();
        let reason = match self.kind {
            RequestKind::OpenCandidate(ids) => {
                info!(
                    "Received open region reply: {reply:?}, region: {ids:?}, elapsed: {elapsed:?}"
                );
                "expect open region reply"
            }
            RequestKind::CloseDowngraded(ids) => {
                info!(
                    "Received close downgraded leader region reply: {reply:?}, region: {ids:?}, elapsed: {elapsed:?}"
                );
                "expect close region reply"
            }
            #[cfg(feature = "enterprise")]
            RequestKind::OpenFollower(id) => {
                info!(
                    "Received open region follower reply: {reply:?}, region: {id}, elapsed: {elapsed:?}"
                );
                "expect open region follower reply"
            }
            #[cfg(feature = "enterprise")]
            RequestKind::CloseFollower(id) => {
                info!(
                    "Received close region follower reply: {reply:?}, region: {id}, elapsed: {elapsed:?}"
                );
                "expect close region follower reply"
            }
        };
        match (self.kind, reply) {
            (RequestKind::OpenCandidate(_), InstructionReply::OpenRegions(reply))
            | (RequestKind::CloseDowngraded(_), InstructionReply::CloseRegions(reply)) => Ok(reply),
            #[cfg(feature = "enterprise")]
            (RequestKind::OpenFollower(_), InstructionReply::OpenRegions(reply))
            | (RequestKind::CloseFollower(_), InstructionReply::CloseRegions(reply)) => Ok(reply),
            _ => error::UnexpectedInstructionReplySnafu {
                mailbox_message: msg.to_string(),
                reason,
            }
            .fail(),
        }
    }

    fn new(
        server_addr: &str,
        peer: &Peer,
        kind: RequestKind<'a>,
        instruction: &Instruction,
        tracing: Option<TracingContext>,
    ) -> Result<Self> {
        let subject = match kind {
            RequestKind::OpenCandidate(ids) => format!("Open candidate regions: {ids:?}"),
            RequestKind::CloseDowngraded(ids) => format!("Close downgraded regions: {ids:?}"),
            #[cfg(feature = "enterprise")]
            RequestKind::OpenFollower(id) => format!("Open a follower region: {id}"),
            #[cfg(feature = "enterprise")]
            RequestKind::CloseFollower(id) => format!("Close a follower region: {id}"),
        };
        Ok(Self {
            kind,
            channel: Channel::Datanode(peer.id),
            message: utils::build_message(server_addr, peer, &subject, instruction, tracing)?,
        })
    }
}

enum RequestKind<'a> {
    OpenCandidate(&'a [RegionId]),
    CloseDowngraded(&'a [RegionId]),
    #[cfg(feature = "enterprise")]
    OpenFollower(RegionId),
    #[cfg(feature = "enterprise")]
    CloseFollower(RegionId),
}

pub(crate) fn open_region(
    datanode_id: DatanodeId,
    id: RegionId,
    info: &RegionInfo,
    reason: OpenRegionReason,
) -> OpenRegion {
    OpenRegion::new(
        ident(datanode_id, id, info.engine.clone()),
        &info.region_storage_path,
        info.region_options.clone(),
        info.region_wal_options.clone(),
        true,
        Some(reason),
        RegionRequirements::object_storage(),
    )
}

fn ident(datanode_id: DatanodeId, id: RegionId, engine: String) -> RegionIdent {
    RegionIdent {
        datanode_id,
        table_id: id.table_id(),
        region_number: id.region_number(),
        engine,
    }
}

#[cfg(test)]
mod tests {
    use common_catalog::consts::MITO2_ENGINE;
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;
    use crate::procedure::test_util;

    #[test]
    fn test_region_request_payloads() {
        // A nonempty parent distinguishes propagated traces from empty mailbox headers.
        let subscriber = tracing_subscriber::registry().with(tracing_opentelemetry::layer());
        tracing::subscriber::with_default(subscriber, || {
            let parent = TracingContext::from_json(
                r#"{"traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-1234567890123456-01"}"#,
            );
            let _span = parent
                .attach(tracing::info_span!("region_request"))
                .entered();
            let trace = TracingContext::from_current_span().to_w3c();
            assert!(trace.contains_key("traceparent"));

            let peer = Peer::empty(2);
            let ids = [RegionId::new(1024, 1)];
            let info = RegionInfo {
                engine: MITO2_ENGINE.to_string(),
                region_storage_path: "catalog/schema".to_string(),
                region_options: [("ttl".to_string(), "7d".to_string())].into(),
                region_wal_options: test_util::test_region_wal_options(&[1]),
            };
            let batch = vec![open_region(
                peer.id,
                ids[0],
                &info,
                OpenRegionReason::RegionMigration,
            )];
            let (open, regions) =
                RegionRequest::open_candidate("meta", &peer, &ids, batch).unwrap();
            let owner_terms = [(ids[0], 7)].into();
            let close = RegionRequest::close_downgraded("meta", &peer, &ids, &owner_terms).unwrap();
            let expected = OpenRegion {
                region_ident: RegionIdent {
                    datanode_id: peer.id,
                    table_id: 1024,
                    region_number: 1,
                    engine: info.engine.clone(),
                },
                region_storage_path: info.region_storage_path.clone(),
                region_options: info.region_options.clone(),
                region_wal_options: info.region_wal_options.clone(),
                skip_wal_replay: true,
                reason: Some(OpenRegionReason::RegionMigration),
                requirements: RegionRequirements::object_storage(),
                owner_term: None,
            };
            assert_eq!(regions, std::slice::from_ref(&expected));
            assert_eq!(
                HeartbeatMailbox::json_instruction(&open.message).unwrap(),
                Instruction::OpenRegions(regions)
            );
            assert_eq!(
                HeartbeatMailbox::json_instruction(&close.message).unwrap(),
                Instruction::CloseRegions(vec![CloseRegion {
                    region_ident: RegionIdent {
                        engine: String::new(),
                        ..expected.region_ident.clone()
                    },
                    owner_term: Some(7),
                }])
            );
            for request in [open, close] {
                assert_eq!(request.message.header.unwrap().tracing_context, trace);
            }

            #[cfg(feature = "enterprise")]
            {
                let open = RegionRequest::open_follower("meta", &peer, ids[0], &info).unwrap();
                let close = RegionRequest::close_follower("meta", &peer, ids[0], &info).unwrap();
                assert_eq!(
                    HeartbeatMailbox::json_instruction(&close.message).unwrap(),
                    Instruction::CloseRegions(vec![CloseRegion {
                        region_ident: expected.region_ident.clone(),
                        owner_term: None,
                    }])
                );
                assert_eq!(
                    HeartbeatMailbox::json_instruction(&open.message).unwrap(),
                    Instruction::OpenRegions(vec![OpenRegion {
                        reason: Some(OpenRegionReason::RegionFollower),
                        ..expected
                    }])
                );
                for request in [open, close] {
                    assert!(request.message.header.unwrap().tracing_context.is_empty());
                }
            }
        });
    }
}
