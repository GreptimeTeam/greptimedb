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

use common_error::status_code::StatusCode;
use common_meta::instruction::{Instruction, InstructionReply, MetadataCompaction};
use common_meta::peer::Peer;
use common_telemetry::warn;
use snafu::{OptionExt, ensure};
use store_api::storage::RegionId;

use crate::error::{self, Result};
use crate::procedure::utils;
use crate::service::mailbox::{Channel, MailboxRef};

/// Only a confirmed pause grants a lease that can be released early.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MetadataCompactionPause {
    Paused(MetadataCompactionLease),
    Follower(RegionId),
}

/// Identifies a confirmed pause. Dropping the lease leaves the source pause to expire.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct MetadataCompactionLease(RegionId);

impl MetadataCompactionPause {
    /// Uses the remaining operation budget for both the pause and its acknowledgement.
    pub(crate) async fn acquire(
        mailbox: &MailboxRef,
        server_addr: &str,
        source: &Peer,
        region_id: RegionId,
        remaining: Duration,
    ) -> Result<Self> {
        let pause = Instruction::MetadataCompaction(MetadataCompaction::Pause {
            region_id,
            remaining,
        });
        let reply = utils::request_datanode(mailbox, server_addr, source, pause, remaining).await?;
        let InstructionReply::MetadataCompaction(reply) = reply else {
            return error::UnexpectedInstructionReplySnafu {
                mailbox_message: reply.to_string(),
                reason: "expected source metadata compaction pause acknowledgement",
            }
            .fail();
        };
        if let Some(err) = reply.error {
            if err.code == StatusCode::NotLeader {
                return Ok(Self::Follower(region_id));
            }
            return utils::instruction_error_result(
                &err,
                format!(
                    "Failed to pause compaction for {}: {}",
                    region_id, err.message
                ),
            );
        }
        ensure!(
            reply.result,
            error::RetryLaterSnafu {
                reason: format!(
                    "Source {} did not confirm metadata compaction pause",
                    region_id
                )
            }
        );

        Ok(Self::Paused(MetadataCompactionLease(region_id)))
    }
}

impl MetadataCompactionLease {
    /// Releases the source guard early. A lost release leaves the lease to expire.
    pub(crate) async fn release(
        self,
        mailbox: &MailboxRef,
        server_addr: &str,
        source: &Peer,
        timeout: Duration,
    ) {
        let Self(region_id) = self;
        let release = Instruction::MetadataCompaction(MetadataCompaction::Release { region_id });
        let send = async {
            let msg = utils::instruction_message(server_addr, source, &release)?;
            let channel = Channel::Datanode(source.id);
            tokio::time::timeout(timeout, mailbox.send_oneway(&channel, msg))
                .await
                .ok()
                .context(error::ExceededDeadlineSnafu {
                    operation: "Release source metadata compaction",
                })?
        };
        if let Err(err) = send.await {
            warn!(err; "Failed to release source metadata compaction for {region_id}");
        }
    }
}
