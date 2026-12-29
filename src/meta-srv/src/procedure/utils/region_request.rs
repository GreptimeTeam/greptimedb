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

use api::v1::meta::MailboxMessage;
use common_meta::instruction::{
    Instruction, InstructionReply, OpenRegion, OpenRegionReason, SimpleReply,
};
use common_meta::key::datanode_table::RegionInfo;
use common_meta::peer::Peer;
use common_meta::{DatanodeId, RegionIdent};
use common_telemetry::info;
use common_telemetry::tracing_context::TracingContext;
use store_api::region_request::RegionRequirements;
use store_api::storage::RegionId;
use tokio::time::Instant;

use crate::error::{self, Error, Result};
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
    /// Opens a follower without replaying the WAL.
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

    /// Closes a follower with its persisted engine name.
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
            &Instruction::CloseRegions(vec![ident(peer.id, id, info.engine.clone())]),
            None,
        )
    }

    pub(crate) fn close_downgraded(
        server_addr: &str,
        peer: &Peer,
        ids: &'a [RegionId],
    ) -> Result<Self> {
        // The datanode only uses the region id for close.
        let regions = ids
            .iter()
            .map(|&id| ident(peer.id, id, String::new()))
            .collect();
        Self::new(
            server_addr,
            peer,
            RequestKind::CloseDowngraded(ids),
            &Instruction::CloseRegions(regions),
            Some(TracingContext::from_current_span()),
        )
    }

    /// Only a timeout while waiting for the reply is eligible for the caller's retry policy.
    pub async fn send(
        self,
        mailbox: &MailboxRef,
        timeout: Duration,
        on_timeout: impl FnOnce(Error) -> Error,
    ) -> Result<SimpleReply> {
        let start = Instant::now();
        let receiver = mailbox.send(&self.channel, self.message, timeout).await?;
        let msg = match receiver.await {
            Err(err @ Error::MailboxTimeout { .. }) => return Err(on_timeout(err)),
            result => result?,
        };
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

/// A batch of regions to open on a migration candidate without replaying the WAL.
#[derive(Debug)]
pub(crate) struct RegionOpener {
    datanode_id: DatanodeId,
    regions: Vec<OpenRegion>,
}

impl RegionOpener {
    pub(crate) fn new(datanode_id: DatanodeId, capacity: usize) -> Self {
        Self {
            datanode_id,
            regions: Vec::with_capacity(capacity),
        }
    }

    pub(crate) fn add_region(&mut self, id: RegionId, info: &RegionInfo, reason: OpenRegionReason) {
        self.regions
            .push(open_region(self.datanode_id, id, info, reason));
    }

    /// Serialize before acquiring pauses. The pause step consumes the batch before send.
    pub(crate) fn prepare<'a>(
        self,
        server_addr: &str,
        peer: &Peer,
        ids: &'a [RegionId],
    ) -> Result<(RegionRequest<'a>, Vec<OpenRegion>)> {
        let instruction = Instruction::OpenRegions(self.regions);
        let request = RegionRequest::new(
            server_addr,
            peer,
            RequestKind::OpenCandidate(ids),
            &instruction,
            Some(TracingContext::from_current_span()),
        )?;
        Ok((request, instruction.into_open_regions().unwrap_or_default()))
    }

    #[cfg(test)]
    pub(crate) fn regions(&self) -> &[OpenRegion] {
        &self.regions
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

fn open_region(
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
