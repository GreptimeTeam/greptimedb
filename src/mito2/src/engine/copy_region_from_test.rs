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
use std::{assert_matches, fs};

use api::v1::Rows;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use object_store::layers::mock::{Error as MockError, ErrorKind, MockLayerBuilder};
use store_api::region_engine::{MitoCopyRegionFromRequest, RegionEngine, RegionRole};
use store_api::region_request::{RegionFlushRequest, RegionRequest};
use store_api::storage::{RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::pending_tail_test::commit_edit;
use crate::error::Error;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, owner_edit, put_rows, rows_schema,
};

/// A physical copy relabels the bytes under a new creator, so the target inherits no proof of the
/// numbers inside them: the copy states nothing about the numbering it carries.
#[tokio::test]
async fn test_copy_region_from_drops_the_row_sequence_proof() {
    use crate::test_util::{build_rows_for_key, flush_region};

    let mut env = TestEnv::with_prefix("copy-region-row-sequence-proof").await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let source_id = RegionId::new(1, 1);
    let target_id = RegionId::new(1, 2);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let schema = rows_schema(&request);
    for id in [source_id, target_id] {
        engine
            .handle_request(id, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
    }
    put_rows(
        &engine,
        source_id,
        Rows {
            schema,
            rows: build_rows_for_key("0", 0, 3, 0),
        },
    )
    .await;
    flush_region(&engine, source_id, None).await;
    let source_file = engine
        .get_region(source_id)
        .unwrap()
        .version()
        .ssts
        .levels()[0]
        .files()
        .next()
        .expect("the preserving flush writes one file")
        .meta_ref()
        .clone();
    assert!(source_file.has_original_row_sequences());

    let copied = engine
        .copy_region_from(
            target_id,
            MitoCopyRegionFromRequest {
                source_region_id: source_id,
                parallelism: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(vec![source_file.file_id], copied.copied_file_ids);

    let target = engine.get_region(target_id).unwrap();
    let installed = target.version();
    let copy = installed.ssts.levels()[0].files[&source_file.file_id].meta_ref();
    assert_eq!(target_id, copy.region_id);
    assert_eq!(None, copy.row_sequence_provenance);
    assert!(!copy.has_original_row_sequences());
    let manifest = target.manifest_ctx.manifest().await;
    assert_eq!(
        None,
        manifest.files[&source_file.file_id].row_sequence_provenance
    );
}

/// A copy keeps the source's `FileId` but names itself the creator. Re-importing the source's own
/// `(source, file_id)` metadata is an add-only edit whose slot already holds the copy's
/// `(target, file_id)` handle: admission looks the slot up, misses on the creator, and drops the
/// caller's proof, so the slot must end up naming the creator the manifest commits.
#[tokio::test]
async fn test_reimport_of_copied_file_id_replaces_the_copy_handle() {
    use crate::manifest::action::RegionEdit;
    use crate::sst::file::RegionFileId;
    use crate::test_util::{build_rows_for_key, flush_region};

    let mut env = TestEnv::with_prefix("copy-region-reimport").await;
    let mut config = MitoConfig {
        schedule_compaction_after_edit: false,
        ..Default::default()
    };
    // The test copies the index the flush produced.
    config.index.build_mode = crate::config::IndexBuildMode::Sync;
    let engine = env.create_engine(config).await;
    let source_id = RegionId::new(1, 1);
    let target_id = RegionId::new(1, 2);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build_with_index();
    let schema = rows_schema(&request);
    for id in [source_id, target_id] {
        engine
            .handle_request(id, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
    }
    put_rows(
        &engine,
        source_id,
        Rows {
            schema,
            rows: build_rows_for_key("0", 0, 3, 0),
        },
    )
    .await;
    flush_region(&engine, source_id, None).await;
    let source_file = engine
        .get_region(source_id)
        .unwrap()
        .version()
        .ssts
        .levels()[0]
        .files()
        .next()
        .expect("the flush writes one file")
        .meta_ref()
        .clone();
    assert!(source_file.has_original_row_sequences());
    // The copy carries the source's index, so the slot refresh for an up-to-date index must not
    // keep the copied handle.
    assert!(source_file.exists_index());

    engine
        .copy_region_from(
            target_id,
            MitoCopyRegionFromRequest {
                source_region_id: source_id,
                parallelism: 1,
            },
        )
        .await
        .unwrap();
    let target = engine.get_region(target_id).unwrap();
    let copy = target.version().ssts.levels()[0].files[&source_file.file_id]
        .meta_ref()
        .clone();
    assert_eq!(target_id, copy.region_id);
    assert_eq!(None, copy.row_sequence_provenance);

    // The admission lookup runs and misses on the creator, so the incoming `(source, file_id)`
    // replaces the copy's `(target, file_id)` handle.
    engine
        .edit_region(
            target_id,
            RegionEdit {
                files_to_add: vec![source_file.clone().into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let target = engine.get_region(target_id).unwrap();
    let version = target.version();
    for level in version.ssts.levels() {
        if let Some(handle) = level.files.get(&source_file.file_id) {
            assert_eq!(
                RegionFileId::new(source_id, source_file.file_id),
                handle.file_id(),
                "the copy's handle must leave its slot instead of staying under another creator"
            );
        }
    }
    assert_eq!(
        source_id,
        version.ssts.levels()[0].files[&source_file.file_id].region_id()
    );
    let manifest = target.manifest_ctx.manifest().await;
    assert_eq!(
        source_id, manifest.files[&source_file.file_id].region_id,
        "the re-imported creator is what the manifest commits"
    );

    // The inverse order is handled the same way: re-installing the copy's own metadata takes the
    // slot back, so the version never names a creator the manifest does not.
    engine
        .edit_region(
            target_id,
            RegionEdit {
                files_to_add: vec![copy.clone().into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let target = engine.get_region(target_id).unwrap();
    assert_eq!(
        target_id,
        target.version().ssts.levels()[0].files[&source_file.file_id].region_id()
    );
    let manifest = target.manifest_ctx.manifest().await;
    assert_eq!(target_id, manifest.files[&source_file.file_id].region_id);
}

#[tokio::test]
async fn test_engine_copy_region_from() {
    common_telemetry::init_default_ut_logging();

    test_engine_copy_region_from_with_format(true, true).await;
    test_engine_copy_region_from_with_format(true, false).await;
    test_engine_copy_region_from_with_format(false, true).await;
    test_engine_copy_region_from_with_format(false, false).await;
}

async fn test_engine_copy_region_from_with_format(flat_format: bool, with_index: bool) {
    let mut env = TestEnv::with_prefix("copy-region-from").await;
    let mut config = MitoConfig {
        default_flat_format: flat_format,
        ..Default::default()
    };
    // The test checks the index files the flush produced are copied.
    config.index.build_mode = crate::config::IndexBuildMode::Sync;
    let engine = env.create_engine(config).await;
    // Creates a source region and adds some data
    let source_region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new().build();
    if with_index {
        request
            .column_metadatas
            .iter_mut()
            .find(|c| c.column_schema.name == "tag_0")
            .unwrap()
            .column_schema
            .set_inverted_index(true);
    }

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(source_region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 42),
    };
    put_rows(&engine, source_region_id, rows).await;
    engine
        .handle_request(
            source_region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();
    commit_edit(&engine, source_region_id, owner_edit()).await;

    // Creates a target region and enters staging mode
    let target_region_id = RegionId::new(1, 2);
    engine
        .handle_request(target_region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    common_telemetry::debug!("copy region from");
    let resp = engine
        .copy_region_from(
            target_region_id,
            MitoCopyRegionFromRequest {
                source_region_id,
                parallelism: 1,
            },
        )
        .await
        .unwrap();

    let manifest = engine
        .get_region(target_region_id)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    assert_eq!(manifest.owner, None);
    assert!(!manifest.files.is_empty());
    for meta in manifest.files.values() {
        assert_eq!(meta.region_id, target_region_id);
        assert_eq!(meta.exists_index(), with_index);
    }

    let source_region_dir = format!("{}/data/test/1_0000000001", env.data_home().display());
    let source_region_files = collect_filename_in_dir(&source_region_dir);
    let target_region_dir = format!("{}/data/test/1_0000000002", env.data_home().display());
    let target_region_files = collect_filename_in_dir(&target_region_dir);
    assert_eq!(source_region_files, target_region_files);

    if with_index {
        let source_region_index_files =
            collect_filename_in_dir(&format!("{}/index", source_region_dir));
        let target_region_index_files =
            collect_filename_in_dir(&format!("{}/index", target_region_dir));
        assert_eq!(source_region_index_files, target_region_index_files);
    }
    common_telemetry::debug!("copy region from again");
    let resp2 = engine
        .copy_region_from(
            target_region_id,
            MitoCopyRegionFromRequest {
                source_region_id,
                parallelism: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(resp.copied_file_ids, resp2.copied_file_ids);
}

#[tokio::test]
async fn test_engine_copy_region_failure() {
    common_telemetry::init_default_ut_logging();
    test_engine_copy_region_failure_with_format(false).await;
    test_engine_copy_region_failure_with_format(true).await;
}

async fn test_engine_copy_region_failure_with_format(flat_format: bool) {
    let mock_layer = MockLayerBuilder::default()
        .copy_interceptor(Arc::new(|from, _, _args| {
            if from.contains(".puffin") {
                Some(Err(MockError::new(ErrorKind::Unexpected, "mock err")))
            } else {
                None
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let mut config = MitoConfig {
        default_flat_format: flat_format,
        ..Default::default()
    };
    // The test checks the index files the flush produced exist before copying.
    config.index.build_mode = crate::config::IndexBuildMode::Sync;
    let engine = env.create_engine(config).await;
    // Creates a source region and adds some data
    let source_region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new().build();
    request
        .column_metadatas
        .iter_mut()
        .find(|c| c.column_schema.name == "tag_0")
        .unwrap()
        .column_schema
        .set_inverted_index(true);

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(source_region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 42),
    };
    put_rows(&engine, source_region_id, rows).await;
    engine
        .handle_request(
            source_region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();
    let source_region_dir = format!("{}/data/test/1_0000000001", env.data_home().display());
    assert_file_num_in_dir(&source_region_dir, 1);
    assert_file_num_in_dir(&format!("{}/index", source_region_dir), 1);
    let source_region_files = collect_filename_in_dir(&source_region_dir);
    let source_region_index_files =
        collect_filename_in_dir(&format!("{}/index", source_region_dir));

    // Creates a target region and enters staging mode
    let target_region_id = RegionId::new(1, 2);
    engine
        .handle_request(target_region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let err = engine
        .copy_region_from(
            target_region_id,
            MitoCopyRegionFromRequest {
                source_region_id,
                parallelism: 1,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::StorageUnavailable);

    // Check target region directory is empty
    let target_region_dir = format!("{}/data/test/1_0000000002", env.data_home().display());
    assert_file_num_in_dir(&target_region_dir, 0);
    assert!(!fs::exists(format!("{}/index", target_region_dir)).unwrap());

    // Check source region directory is not affected
    let source_region_dir = format!("{}/data/test/1_0000000001", env.data_home().display());
    assert_file_num_in_dir(&source_region_dir, 1);
    assert_file_num_in_dir(&format!("{}/index", source_region_dir), 1);
    assert_eq!(
        source_region_files,
        collect_filename_in_dir(&source_region_dir)
    );
    assert_eq!(
        source_region_index_files,
        collect_filename_in_dir(&format!("{}/index", source_region_dir))
    );
}

fn assert_file_num_in_dir(dir: &str, expected_num: usize) {
    let files = fs::read_dir(dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .filter(|f| f.metadata().unwrap().is_file())
        .collect::<Vec<_>>();
    assert_eq!(
        files.len(),
        expected_num,
        "The number of files in the directory should be {}, got: {:?}",
        expected_num,
        files
    );
}

fn collect_filename_in_dir(dir: &str) -> Vec<String> {
    let mut files = fs::read_dir(dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .filter(|f| f.metadata().unwrap().is_file())
        .map(|f| {
            f.path()
                .to_string_lossy()
                .rsplit("/")
                .last()
                .unwrap()
                .to_string()
        })
        .collect::<Vec<_>>();
    files.sort_unstable();

    files
}

/// A downgrading leader still commits the copy edit to the manifest, so the version must
/// install it too.
#[tokio::test]
async fn test_copy_region_from_installs_edit_after_downgrade() {
    use std::sync::Mutex;
    use std::sync::mpsc;
    use std::time::Duration;

    use store_api::region_engine::SettableRegionRoleState;

    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let started_tx = Mutex::new(Some(started_tx));
    let resume_rx = Mutex::new(resume_rx);
    let mock_layer = MockLayerBuilder::default()
        .copy_interceptor(Arc::new(move |_, _, _| {
            // Holds the first copy until the test has downgraded the target.
            if let Some(started_tx) = started_tx.lock().unwrap().take() {
                started_tx.send(()).unwrap();
                resume_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(30))
                    .expect("the test did not resume the copy");
            }
            None
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let engine = env.create_engine(MitoConfig::default()).await;
    let source_region_id = RegionId::new(1, 1);
    let target_region_id = RegionId::new(1, 2);
    let request = CreateRequestBuilder::new().build();
    for region_id in [source_region_id, target_region_id] {
        engine
            .handle_request(region_id, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
    }
    put_rows(
        &engine,
        source_region_id,
        Rows {
            schema: rows_schema(&request),
            rows: build_rows(0, 42),
        },
    )
    .await;
    engine
        .handle_request(
            source_region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    let copy = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .copy_region_from(
                    target_region_id,
                    MitoCopyRegionFromRequest {
                        source_region_id,
                        parallelism: 1,
                    },
                )
                .await
        }
    });
    // Bounded so a copy that fails before the interceptor fails the test.
    tokio::task::spawn_blocking(move || {
        started_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("the copy did not reach the interceptor")
    })
    .await
    .unwrap();
    engine
        .set_region_role_state_gracefully(
            target_region_id,
            SettableRegionRoleState::DowngradingLeader,
        )
        .await
        .unwrap();
    resume_tx.send(()).unwrap();

    let copied = copy.await.unwrap().unwrap();
    assert_eq!(1, copied.copied_file_ids.len());
    let target = engine.get_region(target_region_id).unwrap();
    let manifest = target.manifest_ctx.manifest().await;
    assert!(manifest.files.contains_key(&copied.copied_file_ids[0]));
    assert!(
        target.version().ssts.levels()[0]
            .files
            .contains_key(&copied.copied_file_ids[0])
    );
}

#[tokio::test]
async fn test_engine_copy_region_invalid_args() {
    common_telemetry::init_default_ut_logging();
    test_engine_copy_region_invalid_args_with_format(false).await;
    test_engine_copy_region_invalid_args_with_format(true).await;
}

async fn test_engine_copy_region_invalid_args_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    let err = engine
        .copy_region_from(
            region_id,
            MitoCopyRegionFromRequest {
                source_region_id: RegionId::new(2, 1),
                parallelism: 1,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    let err = engine
        .copy_region_from(
            region_id,
            MitoCopyRegionFromRequest {
                source_region_id: RegionId::new(1, 1),
                parallelism: 1,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments);
}

#[tokio::test]
async fn test_engine_copy_region_unexpected_state() {
    common_telemetry::init_default_ut_logging();
    test_engine_copy_region_unexpected_state_with_format(false).await;
    test_engine_copy_region_unexpected_state_with_format(true).await;
}

async fn test_engine_copy_region_unexpected_state_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();

    let err = engine
        .copy_region_from(
            region_id,
            MitoCopyRegionFromRequest {
                source_region_id: RegionId::new(1, 2),
                parallelism: 1,
            },
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionState { .. }
    )
}

/// Regression for #8865: `copy_region_from` must not carry the source region's
/// `FileMeta::preserve_row_sequence` trust marker into the target region, whose
/// sequence domain is independent. The copied file's physical per-row sequences
/// belong to the source region only; trusting them in the target would let an
/// exact sequence-range request replay source rows as if they were target
/// sequences. The marker must be cleared so the target fails closed with
/// `SequenceRangeUnsupported` instead.
#[tokio::test]
async fn test_copy_region_from_clears_preserve_row_sequence_marker() {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::with_prefix("copy-region-from-preserve-sequence").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    // Source and target regions both preserve per-row sequences.
    let source_region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = rows_schema(&request);

    engine
        .handle_request(source_region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 42),
    };
    put_rows(&engine, source_region_id, rows).await;
    engine
        .handle_request(
            source_region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    // The flushed source file keeps the trust marker: the source region's own
    // sequence domain is intact.
    let source_manifest = engine
        .get_region(source_region_id)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    assert_eq!(1, source_manifest.files.len());
    assert!(
        source_manifest
            .files
            .values()
            .all(|meta| meta.preserve_row_sequence),
        "source files must keep the preserve_row_sequence marker"
    );

    let target_region_id = RegionId::new(1, 2);
    engine
        .handle_request(target_region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    engine
        .copy_region_from(
            target_region_id,
            MitoCopyRegionFromRequest {
                source_region_id,
                parallelism: 1,
            },
        )
        .await
        .unwrap();

    // The copied file in the target must NOT be trusted: its physical per-row
    // sequences belong to the source region's independent sequence domain.
    // Both the `preserve_row_sequence` marker and the source-domain max
    // `sequence` hint must be cleared, so exact reads fail closed instead of
    // silently skipping the file as "proven disjoint".
    let target_manifest = engine
        .get_region(target_region_id)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    assert_eq!(1, target_manifest.files.len());
    assert!(
        target_manifest
            .files
            .values()
            .all(|meta| !meta.preserve_row_sequence),
        "copied files must have the preserve_row_sequence marker cleared"
    );
    assert!(
        target_manifest
            .files
            .values()
            .all(|meta| meta.sequence.is_none()),
        "copied files must have their source-domain sequence hint cleared"
    );

    // An exact sequence-range request intersecting the copied rows' sequences
    // (rows 3..=7 in the source domain) must fail closed with
    // `SequenceRangeUnsupported` instead of replaying source-domain rows.
    let err = engine
        .scanner(
            target_region_id,
            ScanRequest {
                memtable_min_sequence: Some(2),
                memtable_max_sequence: Some(7),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expected sequence-range unsupported error");
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "unexpected err: {err}"
    );
    assert_eq!(err.status_code(), StatusCode::Unsupported);

    // Sanity: the source region keeps the marker and still serves the same
    // exact range with its own row-level sequences (3..=7, 5 rows).
    let stream = engine
        .scan_to_stream(
            source_region_id,
            ScanRequest {
                memtable_min_sequence: Some(2),
                memtable_max_sequence: Some(7),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        5, row_count,
        "source exact range should return rows with sequence 3..=7"
    );
}

#[rstest::rstest]
#[case::physical_copy(false, false)]
#[case::remap_references(true, false)]
#[case::copy_retry(false, true)]
#[tokio::test]
async fn test_narthex_copy_and_remap(#[case] remap: bool, #[case] fail_copy: bool) {
    use crate::manifest::action::RegionEdit;
    use crate::sst::file::FileFormat;
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;
    use crate::test_util::{flush_region, reopen_region};
    use datatypes::value::Value;
    use partition::expr::col;
    use std::collections::HashMap;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::region_engine::{RemapManifestsRequest, SettableRegionRoleState};
    use store_api::region_request::{
        ApplyStagingManifestRequest, EnterStagingRequest, RegionDropRequest,
        StagingPartitionDirective,
    };

    let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = reads.clone();
    let layer = object_store::layers::mock::MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".series") {
                captured.lock().unwrap().push(path.to_owned());
            }
            inner
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new()
        .await
        .with_mock_layer(layer)
        .with_file_ref_manager(Arc::new(
            crate::sst::file_ref::FileReferenceManager::with_gc_enabled(None, true),
        ));
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            sst_meta_cache_size: common_base::readable_size::ReadableSize(0),
            gc: crate::gc::GcConfig {
                enable: true,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let source = RegionId::new(2, 1);
    let target = RegionId::new(2, u32::MAX);
    let peer = RegionId::new(2, 2);
    let mut request = CreateRequestBuilder::new()
        .tag_num(1)
        .field_num(1)
        .insert_option("primary_key_encoding", "sparse")
        .insert_option("sst_format", "narthex")
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let reserved = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    request
        .column_metadatas
        .extend(reserved.column_metadatas.into_iter().take(2));
    request
        .primary_key
        .splice(0..0, reserved.primary_key.into_iter().take(2));
    for region in [source, target] {
        engine
            .handle_request(region, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
    }
    let metadata = engine.get_region(source).unwrap().metadata();
    let put = |label: &str, tsid, value| {
        let key = crate::test_util::sst_util::new_sparse_primary_key(&[label], &metadata, 42, tsid);
        crate::test_util::sparse_metric_put(key, 1000, Some(value))
    };
    for (label, tsid) in [("api", 7), ("worker", 8)] {
        engine
            .handle_request(source, put(label, tsid, 1.0))
            .await
            .unwrap();
        flush_region(&engine, source, None).await;
    }
    let owner = engine.get_region(source).unwrap();
    let source_dir = owner.access_layer.build_region_dir(source);
    let before = owner.manifest_ctx.manifest().await;
    assert_eq!(before.series_indexes.len(), 2);
    if fail_copy {
        let missing = before
            .series_indexes
            .values()
            .next()
            .unwrap()
            .narthex_objects(&source_dir)
            .unwrap()[0]
            .0
            .clone();
        let store = owner.access_layer.object_store();
        let saved = store.read(&missing).await.unwrap().to_bytes();
        store.delete(&missing).await.unwrap();
        assert!(
            engine
                .copy_region_from(
                    target,
                    MitoCopyRegionFromRequest {
                        source_region_id: source,
                        parallelism: 2,
                    }
                )
                .await
                .is_err()
        );
        let destination = engine.get_region(target).unwrap();
        let failed = destination.manifest_ctx.manifest().await;
        assert!(failed.files.is_empty());
        assert!(failed.series_indexes.is_empty());
        let from = owner.access_layer.build_region_dir(source);
        let to = owner.access_layer.build_region_dir(target);
        for (path, _) in before
            .all_files()
            .flat_map(|file| file.narthex_objects(&source_dir).unwrap())
        {
            let target_path = format!("{to}{}", path.strip_prefix(&from).unwrap());
            assert!(
                !store.exists(&target_path).await.unwrap(),
                "partial copy leaked {target_path}"
            );
        }
        for file in before.all_files() {
            let dir = file.narthex_dir(&to).unwrap();
            assert!(
                !store.exists(&dir).await.unwrap(),
                "partial copy leaked {dir}"
            );
        }
        store.write(&missing, saved).await.unwrap();
    }
    if remap {
        engine
            .set_region_role_state_gracefully(source, SettableRegionRoleState::StagingLeader)
            .await
            .unwrap();
        engine
            .handle_request(peer, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
        let partitions = [(target, 7), (peer, 8)].map(|(id, tsid)| {
            let expression = col(store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME)
                .eq(Value::UInt64(tsid))
                .as_json_str()
                .unwrap();
            (id, expression)
        });
        let result = engine
            .remap_manifests(RemapManifestsRequest {
                validate_only: false,
                use_remap_staging_blob: false,
                split_phase: None,
                region_id: source,
                input_regions: vec![source],
                region_mapping: HashMap::from([(source, vec![target, peer])]),
                new_partition_exprs: HashMap::from(partitions.clone()),
            })
            .await
            .unwrap();
        for (dest, partition_expr) in partitions {
            engine
                .handle_request(
                    dest,
                    RegionRequest::EnterStaging(EnterStagingRequest {
                        partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                            partition_expr.clone(),
                        ),
                    }),
                )
                .await
                .unwrap();
            engine
                .handle_request(
                    dest,
                    RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                        partition_expr,
                        central_region_id: source,
                        manifest_path: result.manifest_paths[&dest].clone(),
                    }),
                )
                .await
                .unwrap();
        }
    } else {
        let results = futures::future::join_all((0..2).map(|_| {
            engine.copy_region_from(
                target,
                MitoCopyRegionFromRequest {
                    source_region_id: source,
                    parallelism: 2,
                },
            )
        }))
        .await;
        for result in results {
            assert_eq!(result.unwrap().copied_file_ids.len(), 2);
        }
    }
    let destination = engine.get_region(target).unwrap();
    let after = destination.manifest_ctx.manifest().await;
    assert_eq!(after.files.len(), 2);
    assert_eq!(after.committed_sequence, Some(if remap { 1 } else { 2 }));
    for file in after.files.values() {
        assert_eq!(
            file.sequence.map(|s| s.get()),
            if remap { Some(1) } else { None }
        );
        assert!(!file.preserve_row_sequence);
        assert!(matches!(file.format, FileFormat::NarthexSamples(_)));
        assert_eq!(file.is_effective_target_sequence_trusted(target), remap);
    }

    assert_eq!(
        before
            .series_indexes
            .keys()
            .collect::<std::collections::HashSet<_>>(),
        after.series_indexes.keys().collect()
    );
    if !remap {
        let store = destination.access_layer.object_store();
        let target_dir = destination.access_layer.build_region_dir(target);
        for (id, index) in &before.series_indexes {
            let origins = index.narthex_objects(&source_dir).unwrap();
            let copies = after.series_indexes[id]
                .narthex_objects(&target_dir)
                .unwrap();
            for ((origin, _), (copy, _)) in origins.iter().zip(copies) {
                assert_eq!(
                    store.read(origin).await.unwrap().to_bytes(),
                    store.read(&copy).await.unwrap().to_bytes()
                );
            }
        }
    }
    if !remap && !fail_copy {
        let index = before.series_indexes.values().next().unwrap();
        let copy = &after.series_indexes[&index.file_id];
        let pinned = destination.version();
        // Reimport the source-owned object, then restore the copy before dropping the source.
        for (incoming, previous) in [(index, copy), (copy, index)] {
            engine
                .edit_region(
                    target,
                    RegionEdit {
                        series_indexes_to_add: vec![incoming.clone()],
                        series_indexes_to_remove: vec![previous.file_id()],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let manifest = destination.manifest_ctx.manifest().await;
            assert_eq!(manifest.series_indexes[&index.file_id], *incoming);
            assert_eq!(
                destination.version().ssts.series_indexes()[&index.file_id].file_id(),
                incoming.file_id()
            );
        }
        assert_eq!(
            pinned.ssts.series_indexes()[&index.file_id].file_id(),
            copy.file_id()
        );
    }
    let physical_owner = if remap { source } else { target };
    for meta in after.all_files() {
        assert_eq!(meta.region_id, physical_owner);
        let region_dir = destination.access_layer.build_region_dir(physical_owner);
        let prefix = meta.narthex_dir(&region_dir).unwrap();
        assert!(
            meta.narthex_objects(&destination.access_layer.build_region_dir(physical_owner))
                .unwrap()
                .iter()
                .all(|(path, _)| path.starts_with(&prefix))
        );
        for (path, size) in meta
            .narthex_objects(&destination.access_layer.build_region_dir(physical_owner))
            .unwrap()
        {
            let actual = destination
                .access_layer
                .object_store()
                .stat(&path)
                .await
                .unwrap();
            assert_eq!(actual.content_length(), size);
        }
    }
    // Physical copies survive complete deletion of their source. Remaps retain
    // source-owned objects via references and use the partial-drop contract.
    drop(owner);
    engine
        .handle_request(
            source,
            RegionRequest::Drop(RegionDropRequest {
                partial_drop: remap,
                fast_path: false,
                force: false,
            }),
        )
        .await
        .unwrap();
    if !remap {
        let paths: Vec<_> = before
            .all_files()
            .flat_map(|file| file.narthex_objects(&source_dir).unwrap())
            .map(|(path, _)| path)
            .collect();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let mut exists = false;
                for path in &paths {
                    exists |= destination
                        .access_layer
                        .object_store()
                        .exists(path)
                        .await
                        .unwrap();
                }
                if !exists {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    reopen_region(
        &engine,
        target,
        request.table_dir.clone(),
        true,
        request.options.clone(),
    )
    .await;
    reads.lock().unwrap().clear();
    let exact_request = ScanRequest {
        memtable_min_sequence: Some(0),
        memtable_max_sequence: Some(1),
        exact_sequence_range: true,
        ..Default::default()
    };
    let exact = engine.scan_to_stream(target, exact_request).await;
    let stream = if remap {
        exact.unwrap()
    } else {
        assert!(exact.is_err());
        engine
            .scan_to_stream(target, ScanRequest::default())
            .await
            .unwrap()
    };
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        if remap { 1 } else { 2 }
    );
    let text = batches.pretty_print().unwrap();
    assert!(text.contains("api"));
    assert_eq!(text.contains("worker"), !remap);
    if remap {
        let source_index_dir = format!("{source_dir}index/");
        assert!(
            reads
                .lock()
                .unwrap()
                .iter()
                .any(|path| { path.trim_start_matches('/').starts_with(&source_index_dir) })
        );
    }
    if !remap {
        use futures::TryStreamExt;
        let region = engine.get_region(target).unwrap();
        let version = region.version();
        let mut keys = Vec::new();
        for index in version.ssts.series_indexes().values() {
            let reader = crate::series_index::columnar::reader::ColumnarReader::open(
                region.access_layer.object_store().clone(),
                index.clone(),
                &region.access_layer.build_region_dir(target),
            )
            .await
            .unwrap();
            keys.extend(
                reader
                    .read_full_keys(index.time_range())
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(keys.len(), 2);
    }
    let assert_target_indexes = || {
        let region = engine.get_region(target).unwrap();
        let version = region.version();
        assert_eq!(
            version.ssts.series_indexes().len(),
            before.series_indexes.len()
        );
        for (id, file) in version.ssts.series_indexes() {
            assert_eq!(file.region_id(), physical_owner);
            assert!(before.series_indexes.contains_key(id));
        }
    };
    assert_target_indexes();
    reads.lock().unwrap().clear();
    crate::engine::compaction_test::compact(&engine, target).await;
    assert!(
        reads.lock().unwrap().is_empty(),
        "sample compaction read a series file"
    );
    assert_target_indexes();
    let compacted = engine.get_region(target).unwrap();
    assert!(
        compacted
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
            .all(|file| file.meta_ref().region_id == target
                && matches!(file.meta_ref().format, FileFormat::NarthexSamples(_)))
    );
    let result = RecordBatches::try_collect(
        engine
            .scan_to_stream(
                target,
                ScanRequest {
                    memtable_min_sequence: remap.then_some(0),
                    memtable_max_sequence: remap.then_some(1),
                    exact_sequence_range: remap,
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(result.pretty_print().unwrap(), text);
    if !remap && !fail_copy {
        // A second copy uses the compacted samples.
        let next = RegionId::new(2, 3);
        engine
            .handle_request(next, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
        let copy = || {
            engine.copy_region_from(
                next,
                MitoCopyRegionFromRequest {
                    source_region_id: target,
                    parallelism: 2,
                },
            )
        };
        copy().await.unwrap();
        let stream = engine
            .scan_to_stream(next, ScanRequest::default())
            .await
            .unwrap();
        assert_eq!(
            RecordBatches::try_collect(stream)
                .await
                .unwrap()
                .pretty_print()
                .unwrap(),
            text
        );

        // An index published after COPY can be picked up by itself on the next COPY.
        let version = compacted.version();
        let sample = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
            .next()
            .unwrap();
        let index = crate::sst::narthex::write_series(
            &compacted.access_layer,
            None,
            version.metadata.clone(),
            &version
                .ssts
                .series_indexes()
                .values()
                .cloned()
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        let index_id = index.file_id;
        engine
            .edit_region(
                target,
                RegionEdit {
                    series_indexes_to_add: vec![index.into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let result = copy().await.unwrap();
        assert!(result.copied_file_ids.contains(&sample.file_id().file_id()));
        let copied = engine
            .get_region(next)
            .unwrap()
            .manifest_ctx
            .manifest()
            .await;
        assert_eq!(copied.series_indexes[&index_id].region_id, next);
    }
    if remap {
        // Repartition admission remains target-local: a subsequent write wins
        // over imported rows even though the source had larger sequences.
        use futures::TryStreamExt;
        use store_api::region_engine::{BoundTag, QueryScanContext, RawLabelSource};
        engine
            .handle_request(target, put("api", 7, 99.0))
            .await
            .unwrap();
        assert_eq!(
            engine
                .get_region(target)
                .unwrap()
                .version_control
                .committed_sequence(),
            2
        );
        for compact in [false, true] {
            if compact {
                // The two split targets still share the original indexes. A new overlap
                // in the first target must not force COPY to relabel those shared files.
                let first = engine.get_region(target).unwrap();
                let first_before = first.manifest_ctx.manifest().await;
                flush_region(&engine, target, None).await;
                let first_after = first.manifest_ctx.manifest().await;
                let new_sample = first_after
                    .files
                    .values()
                    .find(|file| !first_before.files.contains_key(&file.file_id))
                    .unwrap();

                engine
                    .copy_region_from(
                        peer,
                        MitoCopyRegionFromRequest {
                            source_region_id: target,
                            parallelism: 2,
                        },
                    )
                    .await
                    .unwrap();
                let other = engine.get_region(peer).unwrap();
                let copied = other.manifest_ctx.manifest().await;
                assert!(copied.files.contains_key(&new_sample.file_id));
                for (id, index) in &before.series_indexes {
                    assert_eq!(copied.series_indexes[id], *index);
                }
                crate::engine::compaction_test::compact(&engine, target).await;
            }
            let scan = engine
                .handle_query(
                    target,
                    ScanRequest {
                        distribution: Some(store_api::storage::TimeSeriesDistribution::PerSeries),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let binding = RawLabelSource::PrimaryKey {
                metric_name: Arc::from("copy"),
                physical_metadata: scan.metadata(),
                logical_tags: vec![BoundTag {
                    column_id: 0,
                    name: Arc::from("tag_0"),
                }]
                .into(),
            };
            let source = scan
                .prepare_series(
                    &QueryScanContext::default(),
                    &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(),
                    &binding,
                )
                .await
                .unwrap()
                .unwrap();
            let chunks = source
                .read_series(0..source.num_series())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let values: Vec<_> = chunks
                .iter()
                .flat_map(|chunk| {
                    (0..chunk.time.len()).map(|i| {
                        let datatypes::series::samples::SampleRef::Float(value) =
                            chunk.fields.get(0).unwrap().sample(i)
                        else {
                            panic!("expected float")
                        };
                        value
                    })
                })
                .collect();
            assert_eq!(values, vec![99.0]);
        }
    }
    engine.stop().await.unwrap();
}

// Storage-family rejection must happen before publication, including empty regions.
#[rstest::rstest]
#[case::parquet_to_narthex("flat", "narthex")]
#[case::narthex_to_parquet("narthex", "flat")]
#[tokio::test]
async fn test_region_storage_format_admission(
    #[case] source_format: &str,
    #[case] target_format: &str,
) {
    use crate::manifest::action::RegionEdit;
    use crate::sst::file::{FileFormat, FileMeta, NarthexSamplesMeta, NarthexSeriesIndexMeta};
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::region_request::{AlterKind, RegionAlterRequest, SetRegionOption};

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(Default::default()).await;
    let source = RegionId::new(42, 0);
    let target = RegionId::new(42, 1);
    for (id, format) in [(source, source_format), (target, target_format)] {
        let mut request = CreateRequestBuilder::new()
            .tag_num(1)
            .field_num(1)
            .insert_option("primary_key_encoding", "sparse")
            .insert_option("sst_format", format)
            .build();
        let reserved = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
        request
            .column_metadatas
            .extend(reserved.column_metadatas.into_iter().take(2));
        request
            .primary_key
            .splice(0..0, reserved.primary_key.into_iter().take(2));
        engine
            .handle_request(id, RegionRequest::Create(request))
            .await
            .unwrap();
    }
    let region = engine.get_region(target).unwrap();
    let before = region.manifest_ctx.manifest().await;
    let sequence = region.version_control.current().last_sequence;

    let error = engine
        .handle_request(
            target,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetRegionOptions {
                    options: vec![SetRegionOption::Format(source_format.to_string())],
                },
            }),
        )
        .await
        .unwrap_err();
    assert!(error.output_msg().contains("to or from Narthex"), "{error}");

    // Reapplying the selected storage format is an idempotent operation.
    engine
        .handle_request(
            target,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetRegionOptions {
                    options: vec![SetRegionOption::Format(target_format.to_string())],
                },
            }),
        )
        .await
        .unwrap();

    let error = engine
        .copy_region_from(
            target,
            MitoCopyRegionFromRequest {
                source_region_id: source,
                parallelism: 1,
            },
        )
        .await
        .unwrap_err();
    assert!(
        error
            .output_msg()
            .contains("Cannot copy between Parquet and Narthex"),
        "{error}"
    );

    let foreign_format = if source_format == "narthex" {
        FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
            parts: Default::default(),
        }))
    } else {
        FileFormat::Parquet
    };
    let error = engine
        .edit_region(
            target,
            RegionEdit {
                files_to_add: vec![
                    FileMeta {
                        region_id: target,
                        format: foreign_format,
                        ..Default::default()
                    }
                    .into(),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        error
            .output_msg()
            .contains("does not match the region storage format"),
        "{error}"
    );

    // Index metadata must not bypass the region's storage-family admission.
    let invalid_index_format = if target_format == "narthex" {
        FileFormat::Parquet
    } else {
        FileFormat::NarthexSeriesIndex(Box::new(NarthexSeriesIndexMeta {
            catalog_tail_size: 1,
            parts: Default::default(),
        }))
    };
    let error = engine
        .edit_region(
            target,
            RegionEdit {
                series_indexes_to_add: vec![
                    FileMeta {
                        region_id: target,
                        format: invalid_index_format,
                        ..Default::default()
                    }
                    .into(),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        error
            .output_msg()
            .contains("Series indexes require Narthex"),
        "{error}"
    );
    let after = region.manifest_ctx.manifest().await;
    assert_eq!(before.manifest_version, after.manifest_version);
    assert_eq!(before.sst_format, after.sst_format);
    assert!(after.files.is_empty());
    assert!(after.series_indexes.is_empty());
    assert_eq!(sequence, region.version_control.current().last_sequence);
}

/// The target numbers its writes from its own start, below the sequences stored in copied rows.
#[tokio::test]
async fn test_narthex_copy_keeps_later_writes_above_copied_rows() {
    use datatypes::arrow::array::AsArray;
    use datatypes::arrow::datatypes::Float64Type;

    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{flush_region, sparse_metric_create_request, sparse_metric_put};

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 1);
    let target = RegionId::new(1, 2);
    let request = sparse_metric_create_request("narthex");
    for region in [source, target] {
        engine
            .handle_request(region, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
    }
    let metadata = engine.get_region(source).unwrap().metadata();
    let put = async |region, ts, value| {
        let key = new_sparse_primary_key(&["a"], &metadata, 42, 7);
        engine
            .handle_request(region, sparse_metric_put(key, ts, Some(value)))
            .await
            .unwrap();
    };
    for (ts, value) in [(1000, 1.0), (2000, 2.0)] {
        put(source, ts, value).await;
        flush_region(&engine, source, None).await;
    }
    engine
        .copy_region_from(
            target,
            MitoCopyRegionFromRequest {
                source_region_id: source,
                parallelism: 1,
            },
        )
        .await
        .unwrap();
    put(target, 2000, 20.0).await;

    let stream = engine
        .scan_to_stream(target, ScanRequest::default())
        .await
        .unwrap();
    let mut values = RecordBatches::try_collect(stream)
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            batch
                .df_record_batch()
                .column_by_name("field_0")
                .unwrap()
                .as_primitive::<Float64Type>()
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    values.sort_by(f64::total_cmp);
    assert_eq!(vec![1.0, 20.0], values);
}
