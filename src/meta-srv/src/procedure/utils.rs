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
use common_error::status_code::StatusCode;
use common_meta::instruction::{
    FlushErrorStrategy, FlushRegions, Instruction, InstructionError, InstructionReply,
    MetadataCompaction,
};
use common_meta::peer::Peer;
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{info, warn};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_request::RegionFlushReason;
use store_api::storage::RegionId;
use tokio::time::Instant;

use crate::error::{self, Error, Result};
use crate::handler::HeartbeatMailbox;
use crate::service::mailbox::{Channel, MailboxRef};

pub(crate) enum ErrorStrategy {
    Ignore,
    Retry,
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

pub(crate) fn instruction_to_error(error: &InstructionError, reason: String) -> Error {
    if error.retry_hint.is_retryable() {
        error::RetryLaterSnafu { reason }.build()
    } else {
        error::UnexpectedSnafu { violated: reason }.build()
    }
}

pub(crate) fn instruction_error_result<T>(error: &InstructionError, reason: String) -> Result<T> {
    Err(instruction_to_error(error, reason))
}

/// A follower cannot compact, but cannot serve as the source of a repartition sync.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MetadataCompactionPause {
    Paused(RegionId),
    Follower(RegionId),
}

impl MetadataCompactionPause {
    /// Requests a pause for `remaining`, with a separate bound on waiting for the acknowledgement.
    pub(crate) async fn acquire(
        mailbox: &MailboxRef,
        server_addr: &str,
        source: &Peer,
        region_id: RegionId,
        remaining: Duration,
        timeout: Duration,
    ) -> Result<Self> {
        let pause = Instruction::MetadataCompaction(MetadataCompaction::Pause {
            region_id,
            remaining,
        });
        let reply = request_datanode(mailbox, server_addr, source, pause, timeout).await?;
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
            return instruction_error_result(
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

        Ok(Self::Paused(region_id))
    }

    /// A follower on a normal route can regain leadership on the next heartbeat.
    pub(crate) fn require_paused(&self) -> Result<()> {
        if let Self::Follower(region_id) = self {
            return error::RetryLaterSnafu {
                reason: format!("Source {region_id} is a follower"),
            }
            .fail();
        }
        Ok(())
    }

    /// Releases the source guard early. A lost release leaves the lease to expire.
    pub(crate) async fn release(
        self,
        mailbox: &MailboxRef,
        server_addr: &str,
        source: &Peer,
        timeout: Duration,
    ) {
        let Self::Paused(region_id) = self else {
            return;
        };
        let release = Instruction::MetadataCompaction(MetadataCompaction::Release { region_id });
        let send = async {
            let msg = instruction_message(server_addr, source, &release)?;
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

/// Sends an instruction and maps a missing pusher or lost reply to a procedure retry.
pub(crate) async fn request_datanode(
    mailbox: &MailboxRef,
    server_addr: &str,
    peer: &Peer,
    instruction: Instruction,
    timeout: Duration,
) -> Result<InstructionReply> {
    let ch = Channel::Datanode(peer.id);
    let message = instruction_message(server_addr, peer, &instruction)?;
    let now = std::time::Instant::now();
    let receiver = mailbox.send(&ch, message, timeout).await;

    let receiver = match receiver {
        Ok(receiver) => receiver,
        Err(error::Error::PusherNotFound { .. }) => error::RetryLaterSnafu {
            reason: format!(
                "Pusher not found for {instruction} on datanode {:?}, elapsed: {:?}",
                peer,
                now.elapsed()
            ),
        }
        .fail()?,
        Err(err) => {
            return Err(err);
        }
    };

    match receiver.await {
        Ok(msg) => HeartbeatMailbox::json_reply(&msg),
        Err(error::Error::MailboxChannelClosed { .. }) => error::RetryLaterSnafu {
            reason: format!(
                "Mailbox closed when sending {instruction} to datanode {:?}, elapsed: {:?}",
                peer,
                now.elapsed()
            ),
        }
        .fail()?,
        Err(error::Error::MailboxTimeout { .. }) => {
            let reason = format!(
                "Mailbox received timeout for {instruction} on datanode {:?}, elapsed: {:?}",
                peer,
                now.elapsed()
            );
            error::RetryLaterSnafu { reason }.fail()
        }
        Err(err) => Err(err),
    }
}

fn instruction_message(
    server_addr: &str,
    peer: &Peer,
    instruction: &Instruction,
) -> Result<MailboxMessage> {
    MailboxMessage::json_message(
        &instruction.to_string(),
        &format!("Metasrv@{server_addr}"),
        &format!("Datanode-{}@{}", peer.id, peer.addr),
        common_time::util::current_time_millis(),
        instruction,
        Some(TracingContext::from_current_span().to_w3c()),
    )
    .with_context(|_| error::SerializeToJsonSnafu {
        input: instruction.to_string(),
    })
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

/// Flushes the regions on the datanode.
///
/// Retry Or Ignore:
/// - [PusherNotFound](error::Error::PusherNotFound), The datanode is unreachable.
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

    let tracing_ctx = TracingContext::from_current_span();
    let msg = MailboxMessage::json_message(
        &format!("Flush regions: {:?}", region_ids),
        &format!("Metasrv@{}", server_addr),
        &format!("Datanode-{}@{}", datanode.id, datanode.addr),
        common_time::util::current_time_millis(),
        &flush_instruction,
        Some(tracing_ctx.to_w3c()),
    )
    .with_context(|_| error::SerializeToJsonSnafu {
        input: flush_instruction.to_string(),
    })?;

    let ch = Channel::Datanode(datanode.id);
    let now = Instant::now();
    let receiver = mailbox.send(&ch, msg, timeout).await;
    let receiver = match receiver {
        Ok(receiver) => receiver,
        Err(error::Error::PusherNotFound { .. }) => match error_strategy {
            ErrorStrategy::Ignore => {
                warn!(
                    "Failed to flush regions({:?}), the datanode({}) is unreachable(PusherNotFound). Skip flush operation.",
                    region_ids, datanode
                );
                return Ok(());
            }
            ErrorStrategy::Retry => error::RetryLaterSnafu {
                reason: format!(
                    "Pusher not found for flush regions on datanode {:?}, elapsed: {:?}",
                    datanode,
                    now.elapsed()
                ),
            }
            .fail()?,
        },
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

#[cfg(any(test, feature = "mock"))]
pub mod mock {
    use std::io::Error;
    use std::sync::Arc;

    use api::v1::region::region_server::RegionServer;
    use api::v1::region::{RegionResponse, region_request};
    use api::v1::{ResponseHeader, Status as PbStatus};
    use async_trait::async_trait;
    use client::Client;
    use common_grpc::channel_manager::ChannelManager;
    use common_meta::peer::Peer;
    use common_runtime::runtime::BuilderBuild;
    use common_runtime::{Builder as RuntimeBuilder, Runtime};
    use hyper_util::rt::TokioIo;
    use servers::grpc::region_server::{RegionServerHandler, RegionServerRequestHandler};
    use tokio::sync::mpsc;
    use tonic::codec::CompressionEncoding;
    use tonic::transport::Server;
    use tower::service_fn;

    /// An mock implementation of region server that simply echoes the request.
    #[derive(Clone)]
    pub struct EchoRegionServer {
        runtime: Runtime,
        received_requests: mpsc::Sender<region_request::Body>,
    }

    impl EchoRegionServer {
        pub fn new() -> (Self, mpsc::Receiver<region_request::Body>) {
            let (tx, rx) = mpsc::channel(10);
            (
                Self {
                    runtime: RuntimeBuilder::default().worker_threads(2).build().unwrap(),
                    received_requests: tx,
                },
                rx,
            )
        }

        pub fn new_client(&self, datanode: &Peer) -> Client {
            let (client, server) = tokio::io::duplex(1024);

            let handler =
                RegionServerRequestHandler::new(Arc::new(self.clone()), self.runtime.clone());

            tokio::spawn(async move {
                Server::builder()
                    .add_service(
                        RegionServer::new(handler)
                            .accept_compressed(CompressionEncoding::Gzip)
                            .accept_compressed(CompressionEncoding::Zstd)
                            .send_compressed(CompressionEncoding::Gzip)
                            .send_compressed(CompressionEncoding::Zstd),
                    )
                    .serve_with_incoming(futures::stream::iter(vec![Ok::<_, Error>(server)]))
                    .await
            });

            let channel_manager = ChannelManager::new();
            let mut client = Some(client);
            channel_manager
                .reset_with_connector(
                    datanode.addr.clone(),
                    service_fn(move |_| {
                        let client = client.take().unwrap();
                        async move { Ok::<_, Error>(TokioIo::new(client)) }
                    }),
                )
                .unwrap();
            // The mock transport is a single in-memory duplex connection, so both lanes
            // must resolve through this one pre-wired manager.
            #[allow(deprecated)]
            Client::with_manager_and_urls(channel_manager, vec![datanode.addr.clone()])
        }
    }

    #[async_trait]
    impl RegionServerHandler for EchoRegionServer {
        async fn handle(
            &self,
            request: region_request::Body,
        ) -> servers::error::Result<RegionResponse> {
            self.received_requests.send(request).await.unwrap();

            Ok(RegionResponse {
                header: Some(ResponseHeader {
                    status: Some(PbStatus {
                        status_code: 0,
                        err_msg: String::default(),
                        ..Default::default()
                    }),
                }),
                affected_rows: 0,
                extensions: Default::default(),
                metadata: Vec::new(),
                sketch: None,
                failures: Vec::new(),
            })
        }
    }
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
}

#[cfg(test)]
pub mod test_data {
    use std::sync::Arc;

    use chrono::DateTime;
    use common_catalog::consts::MITO2_ENGINE;
    use common_meta::ddl::flow_meta::FlowMetadataAllocator;
    use common_meta::ddl::table_meta::TableMetadataAllocator;
    use common_meta::ddl::{DdlContext, NoopRegionFailureDetectorControl};
    use common_meta::key::TableMetadataManager;
    use common_meta::key::flow::FlowMetadataManager;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::node_manager::NodeManagerRef;
    use common_meta::peer::Peer;
    use common_meta::region_keeper::MemoryRegionKeeper;
    use common_meta::region_registry::LeaderRegionRegistry;
    use common_meta::rpc::router::RegionRoute;
    use common_meta::sequence::SequenceBuilder;
    use common_meta::wal_provider::WalProvider;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use table::metadata::{TableIdent, TableInfo, TableMeta, TableType};
    use table::requests::TableOptions;

    use crate::cache_invalidator::MetasrvCacheInvalidator;
    use crate::handler::{HeartbeatMailbox, Pushers};
    use crate::metasrv::MetasrvInfo;
    use crate::test_util::new_region_route;

    pub fn new_region_routes() -> Vec<RegionRoute> {
        let peers = vec![
            Peer::new(1, "127.0.0.1:4001"),
            Peer::new(2, "127.0.0.1:4002"),
            Peer::new(3, "127.0.0.1:4003"),
        ];
        vec![
            new_region_route(1, &peers, 3),
            new_region_route(2, &peers, 2),
            new_region_route(3, &peers, 1),
        ]
    }

    pub fn new_table_info() -> TableInfo {
        TableInfo {
            ident: TableIdent {
                table_id: 42,
                version: 1,
            },
            name: "my_table".to_string(),
            desc: Some("blabla".to_string()),
            catalog_name: "my_catalog".to_string(),
            schema_name: "my_schema".to_string(),
            meta: TableMeta {
                schema: Arc::new(Schema::new(vec![
                    ColumnSchema::new(
                        "ts".to_string(),
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                    ColumnSchema::new(
                        "my_tag1".to_string(),
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    ColumnSchema::new(
                        "my_tag2".to_string(),
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    ColumnSchema::new(
                        "my_field_column".to_string(),
                        ConcreteDataType::int32_datatype(),
                        true,
                    ),
                ])),
                primary_key_indices: vec![1, 2],
                value_indices: vec![2],
                engine: MITO2_ENGINE.to_string(),
                next_column_id: 3,
                options: TableOptions::default(),
                created_on: DateTime::default(),
                updated_on: DateTime::default(),
                partition_key_indices: vec![],
                column_ids: vec![],
            },
            table_type: TableType::Base,
        }
    }

    pub(crate) fn new_ddl_context(node_manager: NodeManagerRef) -> DdlContext {
        let kv_backend = Arc::new(MemoryKvBackend::new());

        let mailbox_sequence =
            SequenceBuilder::new("test_heartbeat_mailbox", kv_backend.clone()).build();
        let mailbox = HeartbeatMailbox::create(Pushers::default(), mailbox_sequence);
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        let table_metadata_allocator = Arc::new(TableMetadataAllocator::new(
            Arc::new(SequenceBuilder::new("test", kv_backend.clone()).build()),
            Arc::new(WalProvider::default()),
        ));
        let flow_metadata_manager = Arc::new(FlowMetadataManager::new(kv_backend.clone()));
        let flow_metadata_allocator = Arc::new(FlowMetadataAllocator::with_noop_peer_allocator(
            Arc::new(SequenceBuilder::new("test", kv_backend).build()),
        ));
        DdlContext {
            peer_alloc_context_provider: None,
            affinity_fallback: Default::default(),
            affinity_resolver: None,
            node_manager,
            cache_invalidator: Arc::new(MetasrvCacheInvalidator::new(
                mailbox,
                MetasrvInfo {
                    server_addr: "127.0.0.1:4321".to_string(),
                },
            )),
            table_metadata_manager,
            table_metadata_allocator,
            flow_metadata_manager,
            flow_metadata_allocator,
            memory_region_keeper: Arc::new(MemoryRegionKeeper::new()),
            leader_region_registry: Arc::new(LeaderRegionRegistry::default()),
            region_failure_detector_controller: Arc::new(NoopRegionFailureDetectorControl),
            soft_drop_enabled: false,
            soft_drop_retention: None,
            create_database_metadata_committer: None,
        }
    }
}
