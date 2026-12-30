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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::RegionRole;
use store_api::storage::FileId;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::compaction::CompactionOutput;
use crate::compaction::compactor::{Compactor, DefaultCompactor, test_compaction_region_in};
use crate::engine::region_hook::{RegionHook, SstFileInfo};
use crate::error::Error;
use crate::manifest::action::{RegionMetaAction, RegionMetaActionList, RegionPartitionExprChange};
use crate::schedule::RequestCancelResult;
use crate::sst::file::{self, FileHandle};
use crate::test_util::new_noop_file_purger;
use crate::test_util::scheduler_util::SchedulerEnv;

const WINDOW: i64 = 3600;

fn file(level: u8) -> FileMeta {
    FileMeta {
        region_id: RegionId::new(1, 1),
        file_id: FileId::random(),
        level,
        ..Default::default()
    }
}

fn files(add: Vec<FileMeta>, remove: Vec<FileMeta>) -> MergeOutput {
    MergeOutput {
        files_to_add: add,
        files_to_remove: remove,
        compaction_time_window: Some(WINDOW),
        ..Default::default()
    }
}

fn edit_action(add: Vec<FileMeta>, remove: Vec<FileMeta>) -> RegionMetaAction {
    RegionMetaAction::Edit(RegionEdit {
        files_to_add: add.into_iter().map(Into::into).collect(),
        files_to_remove: remove,
        ..Default::default()
    })
}

async fn region_with_files(env: &SchedulerEnv, files: &[FileMeta]) -> CompactionRegion {
    let region = test_compaction_region_in(env).await;
    region
        .manifest_ctx
        .update_manifest_for_compaction(RegionMetaActionList::with_action(RegionMetaAction::Edit(
            RegionEdit {
                files_to_add: files.iter().cloned().map(Into::into).collect(),
                ..Default::default()
            },
        )))
        .await
        .unwrap();
    region
}

fn submission(
    base: &CompactionRegion,
    inputs: &[FileMeta],
    output_count: usize,
) -> (CompactionRegion, CancellableTaskState) {
    let inputs: Vec<_> = inputs
        .iter()
        .map(|f| FileHandle::new(f.clone(), new_noop_file_purger()))
        .collect();
    let outputs = (0..output_count)
        .map(|_| CompactionOutput {
            output_level: 1,
            inputs: inputs.clone(),
            filter_deleted: false,
            flushed_sequence: 0,
            output_time_range: None,
            unselected_ranges: None,
        })
        .collect();
    let unit = CompactionUnit {
        cache_window_start: None,
        inputs,
        outputs,
        time_window_size: WINDOW,
        max_file_size: Some(1024),
    };
    let state = CancellableTaskState::new();
    let mut region = base.clone();
    region.remote_publication = Some(RemotePublication::new(&unit, state.clone()));
    (region, state)
}

/// Uses precisely the pre-hook and manifest API exposed to the EE plugin.
async fn publish(
    region: &CompactionRegion,
    output: MergeOutput,
) -> Result<(RegionEdit, ManifestVersion)> {
    region.invoke_sst_hook(&output).await;
    DefaultCompactor::new_with_cancel_token(CancellationToken::new())
        .update_manifest(region, output)
        .await
}

#[derive(Debug, Default)]
struct SstHook {
    calls: AtomicUsize,
    /// Signals entry and waits for release on the first call only.
    barrier: Option<(Notify, Notify)>,
}

#[async_trait::async_trait]
impl RegionHook for SstHook {
    async fn on_sst_files_written(
        &self,
        _: RegionId,
        _: &RegionMetadataRef,
        files: &[SstFileInfo<'_>],
    ) {
        for file in files {
            assert_eq!(file.file_meta.file_id, file.sst_info_ref.file_id);
        }
        if self.calls.fetch_add(1, Ordering::Relaxed) == 0
            && let Some((entered, resume)) = &self.barrier
        {
            entered.notify_one();
            resume.notified().await;
        }
    }
}

#[rstest::rstest]
#[tokio::test]
async fn test_disjoint_children_publish_from_one_snapshot(#[values(false, true)] with_hook: bool) {
    let env = SchedulerEnv::new().await;
    let a = FileMeta {
        region_id: RegionId::new(1, 2),
        dedup_marker_trusted: true,
        max_row_group_decoded_size: 4096,
        ..file(0)
    };
    let (b, expired) = (file(1), file(0));
    let selected = [a.clone(), b.clone()];
    let base = region_with_files(&env, &[a.clone(), b.clone(), expired.clone()]).await;
    let hook = Arc::new(SstHook::default());
    if with_hook {
        base.plugins.insert::<RegionHookRef>(hook.clone());
    }
    let (merge, merge_state) = submission(&base, &selected, 1);
    let (expire, expire_state) = submission(&base, std::slice::from_ref(&expired), 0);
    let (_, v) = publish(&expire, files(vec![], vec![expired]))
        .await
        .unwrap();
    assert!(expire_state.commit_started());

    // An older executor omits newer metadata, returns inputs in a different
    // order, and can roll one logical output over into several physical SSTs.
    let old_a = FileMeta {
        dedup_marker_trusted: false,
        max_row_group_decoded_size: 0,
        ..a
    };
    let added = vec![file(1), file(1)];
    let result = files(added.clone(), vec![b, old_a]);
    merge.invoke_sst_hook(&result).await;
    assert_eq!(usize::from(with_hook), hook.calls.load(Ordering::Relaxed));
    let (edit, next) = publish(&merge.clone(), result).await.unwrap();
    assert!(merge_state.commit_started());
    assert_eq!(selected.as_slice(), edit.files_to_remove.as_slice());
    assert_eq!(v + 1, next);
    let manifest = base.manifest_ctx.manifest().await;
    assert_eq!(added.len(), manifest.files.len());
    for f in added {
        assert_eq!(manifest.files[&f.file_id].as_ref(), &f);
    }
    assert_eq!(
        2 * usize::from(with_hook),
        hook.calls.load(Ordering::Relaxed)
    );
}

#[tokio::test]
async fn test_publish_original_output_after_add_column() {
    use api::v1::SemanticType;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::region_request::{AddColumn, AlterKind};

    use crate::manifest::action::RegionChange;

    let env = SchedulerEnv::new().await;
    let input = file(0);
    let base = region_with_files(&env, std::slice::from_ref(&input)).await;
    let hook = Arc::new(SstHook::default());
    base.plugins.insert::<RegionHookRef>(hook.clone());
    let (region, _) = submission(&base, std::slice::from_ref(&input), 1);
    let out = file(1);
    let reply = files(vec![out.clone()], vec![input.clone()]);

    let mut builder = RegionMetadataBuilder::from_existing((*base.region_metadata).clone());
    builder
        .bump_version()
        .alter(AlterKind::AddColumns {
            columns: vec![AddColumn {
                column_metadata: ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "new_label",
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Tag,
                    column_id: 123,
                },
                location: None,
            }],
        })
        .unwrap();
    let metadata = Arc::new(builder.build().unwrap());
    let change = RegionChange {
        metadata: metadata.clone(),
        sst_format: FormatType::default(),
        append_mode: Some(base.current_version.options.append_mode),
    };
    base.manifest_ctx
        .manifest_manager
        .write()
        .await
        .update(
            RegionMetaActionList::with_action(RegionMetaAction::Change(change)),
            false,
        )
        .await
        .unwrap();

    publish(&region, reply).await.unwrap();
    let manifest = base.manifest_ctx.manifest().await;
    assert_eq!(metadata, manifest.metadata);
    assert!(!manifest.files.contains_key(&input.file_id));
    assert_eq!(&out, manifest.files[&out.file_id].as_ref());
    assert_eq!(1, hook.calls.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_unguarded_hook_and_leader_policy() {
    let env = SchedulerEnv::new().await;
    let input = [file(0)];
    let base = region_with_files(&env, &input).await;
    let hook = Arc::new(SstHook::default());
    base.plugins.insert::<RegionHookRef>(hook.clone());

    let edit = files(vec![file(1)], vec![]);
    base.invoke_sst_hook(&edit).await;
    assert_eq!(1, hook.calls.load(Ordering::Relaxed));
    DefaultCompactor::new_with_cancel_token(CancellationToken::new())
        .update_manifest(&base, edit)
        .await
        .unwrap();
    assert_eq!(1, hook.calls.load(Ordering::Relaxed));

    let (unit, state) = submission(&base, &input, 1);
    assert!(
        base.manifest_ctx
            .state_control
            .set_role(RegionRole::Follower)
            .is_some()
    );
    assert!(matches!(
        publish(&unit, files(vec![], input.to_vec())).await,
        Err(Error::UpdateManifest { .. })
    ));
    assert_eq!(1, hook.calls.load(Ordering::Relaxed));
    assert!(!state.commit_started());
}

#[tokio::test]
async fn test_revoke_and_cancel_fence_late_clones() {
    let env = SchedulerEnv::new().await;
    let input = [file(0)];
    let base = region_with_files(&env, &input).await;
    let hook = Arc::new(SstHook::default());
    base.plugins.insert::<RegionHookRef>(hook.clone());
    let before = base.manifest_ctx.manifest_version().await;
    for cancel in [false, true] {
        let (region, state) = submission(&base, &input, 1);
        let permit = region.remote_publication.as_ref().unwrap();
        let late = region.clone();
        if cancel {
            assert_eq!(RequestCancelResult::CancelIssued, state.request_cancel());
        } else {
            assert!(permit.revoke());
            assert!(permit.revoke());
        }
        assert!(
            publish(&late, files(vec![file(1)], input.to_vec()))
                .await
                .is_err()
        );
        assert!(permit.revoke());
        assert!(!state.commit_started());
        if !cancel {
            assert!(
                state.mark_commit_started(),
                "local fallback must remain usable"
            );
        }
    }
    assert_eq!(before, base.manifest_ctx.manifest_version().await);
    assert_eq!(0, hook.calls.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_incomplete_or_mismatched_result_has_no_side_effects() {
    let env = SchedulerEnv::new().await;
    let inputs = [file(0), file(1)];
    let base = region_with_files(&env, &inputs).await;
    let hook = Arc::new(SstHook::default());
    base.plugins.insert::<RegionHookRef>(hook.clone());
    let before = base.manifest_ctx.manifest_version().await;
    let (a, b, out) = (inputs[0].clone(), inputs[1].clone(), file(1));
    let foreign = RegionId::new(1, 2);
    for invalid in [
        // A failed/cancelled legacy merge can return Ok with no inputs, or a subset.
        files(vec![], vec![]),
        files(vec![out.clone()], vec![a.clone()]),
        files(vec![], vec![b.clone(), b.clone()]),
        files(
            vec![],
            vec![
                a.clone(),
                FileMeta {
                    region_id: foreign,
                    ..b.clone()
                },
            ],
        ),
        files(vec![b.clone()], inputs.to_vec()), // output aliases a live input
        files(vec![out.clone(), out.clone()], inputs.to_vec()),
        files(
            vec![FileMeta {
                region_id: foreign,
                ..out.clone()
            }],
            inputs.to_vec(),
        ),
        files(
            vec![FileMeta {
                level: file::MAX_LEVEL,
                ..out.clone()
            }],
            inputs.to_vec(),
        ),
        MergeOutput {
            compaction_time_window: Some(WINDOW + 1),
            ..files(vec![], inputs.to_vec())
        },
    ] {
        let (region, state) = submission(&base, &inputs, 1);
        assert!(publish(&region, invalid).await.is_err());
        // Reporting a failure is terminal: even a subsequently valid clone cannot write.
        assert!(
            publish(&region.clone(), files(vec![], inputs.to_vec()))
                .await
                .is_err()
        );
        assert!(!state.commit_started());
    }
    // A failed slice in a shared-input group can leave a partial legacy result
    // with *all* input IDs. Such a group is not an independent submission.
    let (shared_inputs, _) = submission(&base, &inputs, 2);
    assert!(
        publish(&shared_inputs, files(vec![], inputs.to_vec()))
            .await
            .is_err()
    );
    let (expire, _) = submission(&base, &inputs, 0);
    assert!(
        publish(&expire, files(vec![out], inputs.to_vec()))
            .await
            .is_err()
    );
    assert_eq!(0, hook.calls.load(Ordering::Relaxed));
    assert_eq!(before, base.manifest_ctx.manifest_version().await);

    // A complete successful merge may filter every row; it still reports all removals.
    let (merge, _) = submission(&base, &inputs, 1);
    publish(&merge, files(vec![], inputs.to_vec()))
        .await
        .unwrap();
    assert!(base.manifest_ctx.manifest().await.files.is_empty());
}

#[derive(Debug)]
enum RacingEdit {
    RemoveInput,
    UpdateInputSequence,
    ChangePartition,
    ChangeFieldType,
    TakeOutputId,
}

#[rstest::rstest]
#[tokio::test]
async fn test_revalidate_after_hook_without_truncate_marker(
    #[values(
        RacingEdit::RemoveInput,
        RacingEdit::UpdateInputSequence,
        RacingEdit::ChangePartition,
        RacingEdit::ChangeFieldType,
        RacingEdit::TakeOutputId
    )]
    race: RacingEdit,
) {
    let env = SchedulerEnv::new().await;
    let inputs = [file(0)];
    let base = region_with_files(&env, &inputs).await;
    let hook = Arc::new(SstHook {
        calls: AtomicUsize::new(0),
        barrier: Some((Notify::new(), Notify::new())),
    });
    base.plugins.insert::<RegionHookRef>(hook.clone());
    let (region, state) = submission(&base, &inputs, 1);
    let out = file(1);
    let reply = || files(vec![out.clone()], inputs.to_vec());
    let mut commit = Box::pin(publish(&region, reply()));
    let (entered, resume) = hook.barrier.as_ref().unwrap();
    tokio::select! {
        _ = entered.notified() => {},
        result = &mut commit => panic!("returned before the SST hook: {result:?}"),
    }
    assert!(state.commit_started());
    assert!(!region.remote_publication.as_ref().unwrap().revoke());
    assert_eq!(RequestCancelResult::TooLateToCancel, state.request_cancel());
    // All inputs are still current. Only the consumed claim rejects this second callback.
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(10), publish(&region.clone(), reply()))
            .await
            .unwrap(),
        Err(Error::StaleCompactionExecution { .. })
    ));
    assert_eq!(1, hook.calls.load(Ordering::Relaxed));

    let action = match race {
        RacingEdit::RemoveInput => edit_action(vec![], inputs.to_vec()),
        RacingEdit::UpdateInputSequence => edit_action(
            vec![FileMeta {
                sequence: std::num::NonZeroU64::new(7),
                ..inputs[0].clone()
            }],
            vec![],
        ),
        RacingEdit::ChangePartition => {
            RegionMetaAction::PartitionExprChange(RegionPartitionExprChange {
                partition_expr: Some(String::new()),
            })
        }
        RacingEdit::ChangeFieldType => {
            use datatypes::prelude::ConcreteDataType;
            use store_api::metadata::RegionMetadataBuilder;
            use store_api::region_request::{AlterKind, ModifyColumnType};

            use crate::manifest::action::RegionChange;

            let mut builder = RegionMetadataBuilder::from_existing((*base.region_metadata).clone());
            builder
                .bump_version()
                .alter(AlterKind::ModifyColumnTypes {
                    columns: vec![ModifyColumnType {
                        column_name: "v0".into(),
                        target_type: ConcreteDataType::boolean_datatype(),
                    }],
                })
                .unwrap();
            RegionMetaAction::Change(RegionChange {
                metadata: Arc::new(builder.build().unwrap()),
                sst_format: FormatType::default(),
                append_mode: Some(base.current_version.options.append_mode),
            })
        }
        RacingEdit::TakeOutputId => edit_action(vec![out.clone()], vec![]),
    };
    let expected = {
        let mut manager = base
            .manifest_ctx
            .manifest_manager
            .try_write()
            .expect("SST hook must not hold the manifest lock");
        manager
            .update(RegionMetaActionList::with_action(action), false)
            .await
            .unwrap();
        manager.manifest()
    };
    assert!(expected.truncated_entry_id.is_none());
    resume.notify_one();
    let error = commit.await.unwrap_err();
    if matches!(race, RacingEdit::ChangeFieldType) {
        assert!(matches!(error, Error::StaleCompactionExecution { .. }));
    }
    assert_eq!(expected, base.manifest_ctx.manifest().await);
    // A fresh permit also rejects an already-stale proposal *before* the hook.
    let (stale, state) = submission(&base, &inputs, 1);
    assert!(publish(&stale, reply()).await.is_err());
    assert!(!state.commit_started());
    assert_eq!(1, hook.calls.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_index_only_update_keeps_remote_publication_valid() {
    let env = SchedulerEnv::new().await;
    let input = FileMeta {
        region_id: RegionId::new(1, 1),
        file_id: FileId::random(),
        level: 0,
        dedup_marker_trusted: true,
        ..Default::default()
    };
    let base = region_with_files(&env, std::slice::from_ref(&input)).await;
    let schema_version = base.manifest_ctx.manifest().await.metadata.schema_version;
    let mut updated = input.clone();
    updated.index_version = 1;
    updated.index_file_size = 42;
    let publication = base
        .manifest_ctx
        .update_manifest_for_index(
            &crate::region::IndexBuildSource::new(input.clone(), schema_version),
            updated,
        )
        .await
        .unwrap();
    assert!(matches!(
        publication,
        crate::region::IndexPublication::Committed { .. }
    ));

    let (region, state) = submission(&base, std::slice::from_ref(&input), 1);
    let (edit, _) = publish(&region, files(vec![file(1)], vec![input]))
        .await
        .unwrap();
    assert!(state.commit_started());
    assert_eq!(1, edit.files_to_remove.len());
    assert_eq!(1, edit.files_to_remove[0].index_version);
    assert_eq!(42, edit.files_to_remove[0].index_file_size);
}
