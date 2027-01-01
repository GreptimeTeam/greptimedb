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
use common_meta::instruction::{FlushErrorStrategy, FlushRegions, Instruction, InstructionReply};
use common_meta::peer::Peer;
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{info, warn};
use store_api::region_request::RegionFlushReason;
use store_api::storage::RegionId;
use tokio::time::Instant;

use crate::error::{self, Error, Result};
use crate::handler::HeartbeatMailbox;
use crate::procedure::utils;
use crate::service::mailbox::{Channel, MailboxRef};

pub(crate) enum ErrorStrategy {
    Ignore,
    Retry,
}

/// Flushes the regions on the datanode.
///
/// Retry Or Ignore:
/// - [PusherNotFound](error::Error::PusherNotFound), The datanode is unreachable.
/// - [PushMessage](error::Error::PushMessage), The receiver is dropped.
/// - [MailboxChannelClosed](error::Error::MailboxChannelClosed).
/// - Failed to flush region on the Datanode.
///
/// Abort:
/// - [MailboxTimeout](error::Error::MailboxTimeout), Timeout.
/// - [UnexpectedInstructionReply](error::Error::UnexpectedInstructionReply).
/// - [ExceededDeadline](error::Error::ExceededDeadline)
/// - Invalid JSON.
pub(crate) async fn flush_region(
    mailbox: &MailboxRef,
    server_addr: &str,
    region_ids: &[RegionId],
    datanode: &Peer,
    timeout: Duration,
    error_strategy: ErrorStrategy,
    reason: Option<RegionFlushReason>,
) -> Result<()> {
    let mut flush_regions =
        FlushRegions::sync_batch(region_ids.to_vec(), FlushErrorStrategy::TryAll);
    flush_regions.reason = reason;
    let flush_instruction = Instruction::FlushRegions(flush_regions);

    let msg = utils::build_message(
        server_addr,
        datanode,
        &format!("Flush regions: {:?}", region_ids),
        &flush_instruction,
        Some(TracingContext::from_current_span()),
    )?;

    let ch = Channel::Datanode(datanode.id);
    let now = Instant::now();
    let receiver = mailbox.send(&ch, msg, timeout).await;
    let receiver = match receiver {
        Ok(receiver) => receiver,
        Err(err @ (error::Error::PusherNotFound { .. } | error::Error::PushMessage { .. })) => {
            match error_strategy {
                ErrorStrategy::Ignore => {
                    warn!(
                        "Failed to flush regions({:?}), the datanode({}) is unreachable: {}. Skip flush operation.",
                        region_ids, datanode, err
                    );
                    return Ok(());
                }
                ErrorStrategy::Retry => error::RetryLaterSnafu {
                    reason: format!(
                        "Failed to send flush regions to datanode {:?}: {}, elapsed: {:?}",
                        datanode,
                        err,
                        now.elapsed()
                    ),
                }
                .fail()?,
            }
        }
        Err(err) => {
            return Err(err);
        }
    };

    match receiver.await {
        Ok(msg) => {
            let reply = HeartbeatMailbox::json_reply(&msg)?;
            info!(
                "Received flush region reply: {:?}, regions: {:?}, elapsed: {:?}",
                reply,
                region_ids,
                now.elapsed()
            );
            let (result, error) = handle_flush_region_reply(&reply, region_ids, &msg)?;
            if let Some(error) = error {
                match error_strategy {
                    ErrorStrategy::Ignore => {
                        warn!(
                            "Failed to flush regions {:?}, the datanode({}) error is ignored: {}",
                            region_ids,
                            datanode,
                            error.format_all()
                        );
                    }
                    ErrorStrategy::Retry => {
                        if !error.non_retryable.is_empty() {
                            return error::UnexpectedSnafu {
                                violated: format!(
                                    "Failed to flush regions {:?}, the datanode({}) reported non-retryable errors: {}",
                                    region_ids,
                                    datanode,
                                    error.format_non_retryable(),
                                ),
                            }
                            .fail();
                        }
                        return error::RetryLaterSnafu {
                            reason: format!(
                                "Failed to flush regions {:?}, the datanode({}) error is retried: {}",
                                region_ids,
                                datanode,
                                error.format_all(),
                            ),
                        }
                        .fail()?;
                    }
                }
            } else if result {
                info!(
                    "The flush regions {:?} on datanode {:?} is successful, elapsed: {:?}",
                    region_ids,
                    datanode,
                    now.elapsed()
                );
            }

            Ok(())
        }
        Err(Error::MailboxTimeout { .. }) => error::ExceededDeadlineSnafu {
            operation: "Flush regions",
        }
        .fail(),
        Err(error::Error::MailboxChannelClosed { .. }) => match error_strategy {
            ErrorStrategy::Ignore => {
                warn!(
                    "Failed to flush regions({:?}), the datanode({}) is unreachable(MailboxChannelClosed). Skip flush operation.",
                    region_ids, datanode
                );
                Ok(())
            }
            ErrorStrategy::Retry => error::RetryLaterSnafu {
                reason: format!(
                    "Mailbox closed when sending flush region to datanode {:?}, elapsed: {:?}",
                    datanode,
                    now.elapsed()
                ),
            }
            .fail()?,
        },
        Err(err) => Err(err),
    }
}

#[derive(Debug, Default)]
struct FlushRegionErrors {
    retryable: Vec<String>,
    non_retryable: Vec<String>,
}

impl FlushRegionErrors {
    fn is_empty(&self) -> bool {
        self.retryable.is_empty() && self.non_retryable.is_empty()
    }

    fn format_all(&self) -> String {
        self.retryable
            .iter()
            .chain(self.non_retryable.iter())
            .cloned()
            .collect::<Vec<_>>()
            .join("; ")
    }

    fn format_non_retryable(&self) -> String {
        self.non_retryable.join("; ")
    }
}

fn handle_flush_region_reply(
    reply: &InstructionReply,
    region_ids: &[RegionId],
    msg: &MailboxMessage,
) -> Result<(bool, Option<FlushRegionErrors>)> {
    let result = match reply {
        InstructionReply::FlushRegions(flush_reply) => {
            if flush_reply.results.len() != region_ids.len() {
                return error::UnexpectedInstructionReplySnafu {
                    mailbox_message: msg.to_string(),
                    reason: format!(
                        "expect {} region flush result, but got {}",
                        region_ids.len(),
                        flush_reply.results.len()
                    ),
                }
                .fail();
            }

            match flush_reply.overall_success {
                true => (true, None),
                false => {
                    let mut errors = FlushRegionErrors::default();
                    for (region_id, result) in &flush_reply.results {
                        let Err(error) = result else {
                            continue;
                        };
                        let message = format!("{}: {:?}", region_id, error);
                        if error.retry_hint.is_retryable() {
                            errors.retryable.push(message);
                        } else {
                            errors.non_retryable.push(message);
                        }
                    }
                    (false, (!errors.is_empty()).then_some(errors))
                }
            }
        }
        _ => {
            return error::UnexpectedInstructionReplySnafu {
                mailbox_message: msg.to_string(),
                reason: "expect flush region reply",
            }
            .fail();
        }
    };

    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_meta::instruction::{FlushStrategy, Instruction};
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::sequence::SequenceBuilder;

    use super::*;
    use crate::procedure::test_util::{MailboxContext, new_flush_region_reply_for_region};

    #[tokio::test]
    async fn test_flush_region_payload_includes_reason() {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let mailbox_sequence = SequenceBuilder::new("test_flush_region_reason", kv_backend).build();
        let mut mailbox_ctx = MailboxContext::new(mailbox_sequence);

        let datanode = Peer::new(1, "127.0.0.1:4001");
        let region_id = RegionId::new(1024, 1);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(datanode.id), tx)
            .await;

        let mailbox = mailbox_ctx.mailbox().clone();
        let reply_mailbox = mailbox.clone();
        let reply_task = tokio::spawn(async move {
            let response = rx.recv().await.unwrap().unwrap();
            let msg = response.mailbox_message.unwrap();
            let instruction = HeartbeatMailbox::json_instruction(&msg).unwrap();
            let Instruction::FlushRegions(flush_regions) = instruction else {
                panic!("Expected FlushRegions instruction");
            };

            assert_eq!(flush_regions.region_ids, vec![region_id]);
            assert_eq!(flush_regions.strategy, FlushStrategy::Sync);
            assert_eq!(flush_regions.reason, Some(RegionFlushReason::Repartition));

            reply_mailbox
                .on_recv(
                    msg.id,
                    Ok(new_flush_region_reply_for_region(
                        msg.id, region_id, true, None,
                    )),
                )
                .await
                .unwrap();
        });

        flush_region(
            &mailbox,
            "127.0.0.1:3002",
            &[region_id],
            &datanode,
            Duration::from_secs(5),
            ErrorStrategy::Retry,
            Some(RegionFlushReason::Repartition),
        )
        .await
        .unwrap();
        reply_task.await.unwrap();
    }

    #[tokio::test]
    async fn test_flush_region_dropped_receiver() {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let mailbox_sequence =
            SequenceBuilder::new("test_flush_region_dropped_receiver", kv_backend).build();
        let mut mailbox_ctx = MailboxContext::new(mailbox_sequence);
        let datanode = Peer::new(1, "127.0.0.1:4001");
        let region_id = RegionId::new(1024, 1);
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(datanode.id), tx)
            .await;
        drop(rx);
        let mailbox = mailbox_ctx.mailbox().clone();

        flush_region(
            &mailbox,
            "127.0.0.1:3002",
            &[region_id],
            &datanode,
            Duration::from_secs(5),
            ErrorStrategy::Ignore,
            Some(RegionFlushReason::RegionMigration),
        )
        .await
        .unwrap();

        let err = flush_region(
            &mailbox,
            "127.0.0.1:3002",
            &[region_id],
            &datanode,
            Duration::from_secs(5),
            ErrorStrategy::Retry,
            Some(RegionFlushReason::Repartition),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::RetryLater { .. }), "{err:?}");
        assert!(err.is_retryable());
    }
}
