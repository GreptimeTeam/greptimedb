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

use common_error::ext::RetryHint;
use common_error::status_code::StatusCode;
use common_meta::instruction::{
    ApplyStagingManifest, ApplyStagingManifestReply, ApplyStagingManifestsReply, InstructionError,
    InstructionReply, split_phase_of_manifest,
};
use common_telemetry::error;
use futures::future::join_all;
use store_api::region_request::{ApplyStagingManifestRequest, RegionRequest};

use crate::heartbeat::handler::{HandlerContext, InstructionHandler};

/// Imports split manifests into the targets of a private split.
pub struct ApplyPrivateSplitManifestsHandler;

impl InstructionHandler for ApplyPrivateSplitManifestsHandler {
    type Instruction = Vec<ApplyStagingManifest>;

    async fn handle(
        &self,
        ctx: &HandlerContext,
        requests: Self::Instruction,
    ) -> Option<InstructionReply> {
        Some(InstructionReply::ApplyPrivateSplitManifests(
            ApplyStagingManifestsHandler::apply_all(ctx, requests, ImportTarget::PrivateSplit)
                .await,
        ))
    }
}

pub struct ApplyStagingManifestsHandler;

impl InstructionHandler for ApplyStagingManifestsHandler {
    type Instruction = Vec<ApplyStagingManifest>;
    async fn handle(
        &self,
        ctx: &HandlerContext,
        requests: Self::Instruction,
    ) -> Option<InstructionReply> {
        Some(InstructionReply::ApplyStagingManifests(
            Self::apply_all(ctx, requests, ImportTarget::StagingLeader).await,
        ))
    }
}

/// Kind of region that an instruction imports its manifests into.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ImportTarget {
    StagingLeader,
    PrivateSplit,
}

impl ApplyStagingManifestsHandler {
    async fn apply_all(
        ctx: &HandlerContext,
        requests: Vec<ApplyStagingManifest>,
        target: ImportTarget,
    ) -> ApplyStagingManifestsReply {
        let results = join_all(
            requests
                .into_iter()
                .map(|request| Self::handle_apply_staging_manifest(ctx, request, target)),
        )
        .await;
        ApplyStagingManifestsReply::new(results)
    }

    async fn handle_apply_staging_manifest(
        ctx: &HandlerContext,
        request: ApplyStagingManifest,
        target: ImportTarget,
    ) -> ApplyStagingManifestReply {
        let private_split = target == ImportTarget::PrivateSplit;
        let ApplyStagingManifest {
            region_id,
            ref partition_expr,
            central_region_id,
            ref manifest_path,
        } = request;
        common_telemetry::info!(
            "Datanode received apply staging manifest request, region_id: {}, central_region_id: {}, partition_expr: {}, manifest_path: {}",
            region_id,
            central_region_id,
            partition_expr,
            manifest_path
        );
        let not_ready = |exists, error| ApplyStagingManifestReply {
            region_id,
            ready: false,
            exists,
            error,
        };
        // For a private split, the engine decides whether a target that is not a leader can
        // still import.
        if let Err(reply) = ctx.check_region_leader(region_id, "Region is not leader", not_ready)
            && !(private_split && reply.exists)
        {
            return reply;
        }
        // The engine tells the two operations apart by the path only.
        if split_phase_of_manifest(manifest_path).is_some() != private_split {
            return not_ready(
                true,
                Some(InstructionError::new(
                    StatusCode::InvalidArguments,
                    format!("Instruction does not import manifest {manifest_path}"),
                    RetryHint::NonRetryable,
                )),
            );
        }

        match ctx
            .region_server
            .handle_request(
                region_id,
                RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                    partition_expr: partition_expr.clone(),
                    central_region_id,
                    manifest_path: manifest_path.clone(),
                }),
            )
            .await
        {
            Ok(_) => ApplyStagingManifestReply {
                region_id,
                exists: true,
                ready: true,
                error: None,
            },
            Err(err) => {
                error!(err; "Failed to apply staging manifest, region_id: {}", region_id);
                let mut error = InstructionError::from_error(&err);
                // A target of a private split that lost its leadership cannot resume its imports,
                // even if it becomes a leader again.
                if private_split && ctx.region_server.is_region_leader(region_id) != Some(true) {
                    error.retry_hint = RetryHint::NonRetryable;
                }
                ApplyStagingManifestReply {
                    region_id,
                    exists: true,
                    ready: false,
                    error: Some(error),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use api::v1::Rows;
    use common_meta::instruction::{Instruction, RemapManifest, SPLIT_BASE_PREFIX};
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use datatypes::value::Value;
    use mito2::config::MitoConfig;
    use mito2::engine::MITO_ENGINE_NAME;
    use mito2::test_util::{
        CreateRequestBuilder, TestEnv, build_rows, flush_region, put_rows, rows_schema,
    };
    use partition::expr::{PartitionExpr, col};
    use store_api::path_utils::table_dir;
    use store_api::region_engine::{RegionEngine, RegionRole, SplitPhase};
    use store_api::region_request::{
        EnterStagingRequest, PRIVATE_SPLIT_OPTION, StagingPartitionDirective,
    };
    use store_api::storage::RegionId;

    use super::*;
    use crate::error::RegionBusySnafu;
    use crate::heartbeat::handler::RegionHeartbeatResponseHandler;
    use crate::heartbeat::handler::remap_manifest::RemapManifestHandler;
    use crate::region_server::RegionServer;
    use crate::tests::{MockRegionEngine, mock_region_server};

    #[tokio::test]
    async fn test_region_not_exist() {
        let mut mock_region_server = mock_region_server();
        let (mock_engine, _) = MockRegionEngine::new(MITO_ENGINE_NAME);
        mock_region_server.register_engine(mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        let region_id = RegionId::new(1024, 1);
        let reply = ApplyStagingManifestsHandler
            .handle(
                &handler_context,
                vec![ApplyStagingManifest {
                    region_id,
                    partition_expr: "".to_string(),
                    central_region_id: RegionId::new(1024, 9999), // use a dummy value
                    manifest_path: "".to_string(),
                }],
            )
            .await
            .unwrap();
        let replies = reply.expect_apply_staging_manifests_reply();
        let reply = &replies[0];
        assert!(!reply.exists);
        assert!(!reply.ready);
        assert!(reply.error.is_none());
    }

    #[tokio::test]
    async fn test_region_not_leader() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Follower));
            });
        mock_region_server.register_test_region(region_id, mock_engine.clone());
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server.clone(), kv_backend);
        let reply = ApplyStagingManifestsHandler
            .handle(
                &handler_context,
                vec![ApplyStagingManifest {
                    region_id,
                    partition_expr: "".to_string(),
                    central_region_id: RegionId::new(1024, 2),
                    manifest_path: "".to_string(),
                }],
            )
            .await
            .unwrap();
        let replies = reply.expect_apply_staging_manifests_reply();
        let reply = &replies[0];
        assert!(reply.exists);
        assert!(!reply.ready);
        assert!(reply.error.is_some());

        // A target that loses its leadership during the import is lost, even if the error itself is
        // retryable.
        let server = mock_region_server.clone();
        let (leader, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::StagingLeader));
                region_engine.handle_request_mock_fn = Some(Box::new(move |region_id, _| {
                    server.register_test_region(region_id, mock_engine.clone());
                    RegionBusySnafu { region_id }.fail()
                }));
            });
        mock_region_server.register_test_region(region_id, leader);
        let reply = ApplyPrivateSplitManifestsHandler
            .handle(
                &handler_context,
                vec![ApplyStagingManifest {
                    region_id,
                    partition_expr: "".to_string(),
                    central_region_id: RegionId::new(1024, 2),
                    manifest_path: format!("{SPLIT_BASE_PREFIX}1"),
                }],
            )
            .await;
        let Some(InstructionReply::ApplyPrivateSplitManifests(reply)) = reply else {
            panic!("unexpected reply: {reply:?}");
        };
        let error = reply.replies[0].error.as_ref().unwrap();
        assert_eq!(StatusCode::RegionBusy, error.code);
        assert_eq!(RetryHint::NonRetryable, error.retry_hint);
    }

    fn range_expr(col_name: &str, start: i64, end: i64) -> PartitionExpr {
        col(col_name)
            .gt_eq(Value::Int64(start))
            .and(col(col_name).lt(Value::Int64(end)))
    }

    async fn prepare_region(region_server: &RegionServer) {
        let region_specs = [
            (RegionId::new(1024, 1), range_expr("x", 0, 49)),
            (RegionId::new(1024, 2), range_expr("x", 49, 100)),
        ];

        for (region_id, partition_expr) in region_specs {
            let builder = CreateRequestBuilder::new();
            let mut create_req = builder.build();
            create_req.table_dir = table_dir("test", 1024);
            region_server
                .handle_request(region_id, RegionRequest::Create(create_req))
                .await
                .unwrap();
            region_server
                .handle_request(
                    region_id,
                    RegionRequest::EnterStaging(EnterStagingRequest {
                        requirements: store_api::region_request::RegionRequirements::empty(),
                        partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                            partition_expr.as_json_str().unwrap(),
                        ),
                    }),
                )
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn test_private_split_manifest_acknowledges_import() {
        let mut server = mock_region_server();
        let mut env = TestEnv::new().await;
        let mut config = MitoConfig::default();
        config.gc.enable = true;
        let engine = env.create_engine(config).await;
        server.register_engine(Arc::new(engine.clone()));
        let source = RegionId::new(1024, 1);
        let left = RegionId::new(1024, 2);
        let right = RegionId::new(1024, 3);
        let dir = table_dir("test", 1024);
        let create = CreateRequestBuilder::new().table_dir(&dir).build();
        let rows = Rows {
            schema: rows_schema(&create),
            rows: build_rows(0, 2),
        };
        server
            .handle_request(source, RegionRequest::Create(create))
            .await
            .unwrap();
        put_rows(&engine, source, rows).await;
        flush_region(&engine, source, None).await;
        let (_, source_files) = engine.find_memtable_and_sst_stats(source).unwrap();

        let boundary = Value::String("1".into());
        let expressions = HashMap::from([
            (
                left,
                col("tag_0").lt(boundary.clone()).as_json_str().unwrap(),
            ),
            (right, col("tag_0").gt_eq(boundary).as_json_str().unwrap()),
        ]);
        let create = |target, private_split| {
            let mut builder = CreateRequestBuilder::new()
                .table_dir(&dir)
                .partition_expr_json(Some(expressions[&target].clone()));
            if private_split {
                builder = builder.insert_option(PRIVATE_SPLIT_OPTION, "true");
            }
            server.handle_request(target, RegionRequest::Create(builder.build()))
        };
        create(left, true).await.unwrap();
        // The right target models a node that ignored the create-only option.
        create(right, false).await.unwrap();

        let kv = Arc::new(MemoryKvBackend::new());
        let dispatcher = RegionHeartbeatResponseHandler::new(server.clone(), kv.clone());
        let ctx = HandlerContext::new_for_test(server, kv);
        let remap = RemapManifestHandler
            .handle(
                &ctx,
                RemapManifest {
                    region_id: source,
                    input_regions: vec![source],
                    region_mapping: HashMap::from([(source, vec![left, right])]),
                    new_partition_exprs: expressions.clone(),
                    validate_only: false,
                    use_remap_staging_blob: false,
                    split_phase: Some(SplitPhase::Base),
                },
            )
            .await
            .unwrap()
            .expect_remap_manifest_reply();
        assert!(remap.error.is_none(), "{remap:?}");
        let request = |region_id| ApplyStagingManifest {
            region_id,
            central_region_id: source,
            partition_expr: expressions[&region_id].clone(),
            manifest_path: remap.manifest_paths[&region_id].clone(),
        };

        // Each instruction refuses the manifests of the other one, also if the partition
        // expression already matches.
        let reply = ApplyStagingManifestsHandler.handle(&ctx, vec![request(left)]);
        let replies = reply.await.unwrap().expect_apply_staging_manifests_reply();
        assert!(!replies[0].ready && replies[0].error.is_some());
        let private = async |request| {
            let handler = ApplyPrivateSplitManifestsHandler;
            match handler.handle(&ctx, vec![request]).await.unwrap() {
                InstructionReply::ApplyPrivateSplitManifests(mut reply) => reply.replies.remove(0),
                reply => panic!("unexpected reply: {reply}"),
            }
        };
        let mut ordinary = request(right);
        ordinary.manifest_path = "manifest".to_string();
        let reply = private(ordinary).await;
        assert!(!reply.ready && reply.error.is_some());

        let instruction =
            Instruction::ApplyPrivateSplitManifests(vec![request(left), request(right)]);
        let handler = dispatcher.build_handler(&instruction).unwrap().unwrap();
        let reply = handler.handle(&ctx, instruction).await.unwrap();
        let InstructionReply::ApplyPrivateSplitManifests(reply) = reply else {
            panic!("expected private split acknowledgement");
        };
        let [imported, not_private] = reply.replies.as_slice() else {
            panic!("expected one result per request");
        };
        assert!(imported.ready && imported.error.is_none(), "{imported:?}");
        let (_, files) = engine.find_memtable_and_sst_stats(left).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].file_id, source_files[0].file_id);
        assert!(!not_private.ready && not_private.error.is_some());
        assert!(
            engine
                .find_memtable_and_sst_stats(right)
                .unwrap()
                .1
                .is_empty()
        );

        // A target that lost its leadership is lost, so metasrv must not retry the import.
        engine.set_region_role(left, RegionRole::Follower).unwrap();
        let error = private(request(left)).await.error.unwrap();
        assert_eq!(RetryHint::NonRetryable, error.retry_hint);
    }

    #[tokio::test]
    async fn test_apply_staging_manifest() {
        common_telemetry::init_default_ut_logging();
        let mut region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let mut engine_env = TestEnv::new().await;
        let engine = engine_env.create_engine(MitoConfig::default()).await;
        region_server.register_engine(Arc::new(engine.clone()));
        prepare_region(&region_server).await;

        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(region_server, kv_backend);
        let region_id2 = RegionId::new(1024, 2);
        let reply = RemapManifestHandler
            .handle(
                &handler_context,
                RemapManifest {
                    validate_only: false,
                    use_remap_staging_blob: false,
                    split_phase: None,
                    region_id,
                    input_regions: vec![region_id, region_id2],
                    region_mapping: HashMap::from([
                        // [0,49) <- [0, 50)
                        (region_id, vec![region_id]),
                        // [49, 100) <- [0, 50), [50,100)
                        (region_id2, vec![region_id, region_id2]),
                    ]),
                    new_partition_exprs: HashMap::from([
                        (region_id, range_expr("x", 0, 49).as_json_str().unwrap()),
                        (region_id2, range_expr("x", 49, 100).as_json_str().unwrap()),
                    ]),
                },
            )
            .await
            .unwrap();
        let reply = reply.expect_remap_manifest_reply();
        assert!(reply.exists);
        assert!(reply.error.is_none(), "{}", reply.error.unwrap());
        assert_eq!(reply.manifest_paths.len(), 2);
        let manifest_path_1 = reply.manifest_paths[&region_id].clone();
        let manifest_path_2 = reply.manifest_paths[&region_id2].clone();

        let reply = ApplyStagingManifestsHandler
            .handle(
                &handler_context,
                vec![ApplyStagingManifest {
                    region_id,
                    partition_expr: range_expr("x", 0, 49).as_json_str().unwrap(),
                    central_region_id: region_id,
                    manifest_path: manifest_path_1,
                }],
            )
            .await
            .unwrap();
        let replies = reply.expect_apply_staging_manifests_reply();
        let reply = &replies[0];
        assert!(reply.exists);
        assert!(reply.ready);
        assert!(reply.error.is_none());

        // partition expr mismatch
        let reply = ApplyStagingManifestsHandler
            .handle(
                &handler_context,
                vec![ApplyStagingManifest {
                    region_id: region_id2,
                    partition_expr: range_expr("x", 50, 100).as_json_str().unwrap(),
                    central_region_id: region_id,
                    manifest_path: manifest_path_2,
                }],
            )
            .await
            .unwrap();
        let replies = reply.expect_apply_staging_manifests_reply();
        let reply = &replies[0];
        assert!(reply.exists);
        assert!(!reply.ready);
        assert!(reply.error.is_some());
    }
}
