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

use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use object_store::ObjectStore;
use object_store::layers::RetryLayer;
use object_store::layers::mock::{
    ErrorKind, Metadata, MetadataBuilder, OperationContext, Timestamp,
};

use super::*;
use crate::election::object_store::head::{CommitTail, HEAD_FORMAT_VERSION_V2};
use crate::election::object_store::test_util::{
    ALT_SHA256, Backend, ConflictMutation, SAMPLE_SHA256, sample_tail, store,
};

#[tokio::test]
async fn test_head_conditional_create() {
    let b = Backend::default();
    let s = store(&b);
    s.create_initial_head().await.unwrap();
    let before = s.read_head().await.unwrap();
    assert!(s.create_initial_head().await.is_err());
    let after = s.read_head().await.unwrap();
    assert_eq!(before.head(), after.head());
    assert!(s.same_version(before.metadata(), after.metadata()).unwrap());
}

#[tokio::test]
async fn test_head_stale_replace() {
    let b = Backend::default();
    let s = store(&b);
    s.create_initial_head().await.unwrap();
    let old = s.read_head().await.unwrap();
    let next = old.head().clone().with_next_write_seq().unwrap();
    s.replace_head(&old, &next).await.unwrap();
    let before = s.read_head().await.unwrap();
    assert_eq!(
        s.replace_head(&old, &next)
            .await
            .unwrap_err()
            .authority_storage_error()
            .unwrap()
            .kind(),
        ErrorKind::ConditionNotMatch
    );
    let after = s.read_head().await.unwrap();
    assert_eq!(after.head(), &next);
    assert!(s.same_version(before.metadata(), after.metadata()).unwrap());
}

#[tokio::test]
async fn test_head_concurrent_replace() {
    let backend = Backend::default();
    let store = store(&backend);
    store.create_initial_head().await.unwrap();
    let old = store.read_head().await.unwrap();
    let first = old.head().clone().with_next_write_seq().unwrap();
    let second = first.clone().with_next_write_seq().unwrap();
    backend.data.lock().unwrap().write_barrier = Some(Arc::new(tokio::sync::Barrier::new(2)));
    let (left, right) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            store.replace_head(&old, &first),
            store.replace_head(&old, &second)
        )
    })
    .await
    .expect("both conditional writes must reach the barrier");
    {
        let data = backend.data.lock().unwrap();
        assert_eq!(data.write_arrivals, 2);
        assert_eq!(data.max_writes_in_flight, 2);
        assert_eq!(data.writes_in_flight, 0);
    }
    let winner = match (left, right) {
        (Ok(()), Err(error)) => {
            assert_eq!(
                error.authority_storage_error().unwrap().kind(),
                ErrorKind::ConditionNotMatch
            );
            first
        }
        (Err(error), Ok(())) => {
            assert_eq!(
                error.authority_storage_error().unwrap().kind(),
                ErrorKind::ConditionNotMatch
            );
            second
        }
        result => panic!("expected exactly one conditional winner: {result:?}"),
    };
    assert_eq!(store.read_head().await.unwrap().head(), &winner);
}

#[tokio::test]
async fn test_head_missing_no_create() {
    let b = Backend::default();
    let s = store(&b);
    let e = s.read_head().await.unwrap_err();
    assert_eq!(
        e.authority_storage_error().unwrap().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(b.data.lock().unwrap().writes, 0);
}

#[tokio::test]
async fn test_head_missing_metadata() {
    let b = Backend::default();
    let s = store(&b);
    s.create_initial_head().await.unwrap();
    b.data.lock().unwrap().missing_metadata = true;
    assert!(s.read_head().await.is_err());
}

#[tokio::test]
async fn test_head_write_error_not_replayed() {
    for replace in [false, true] {
        let backend = Backend::default();
        let store = store(&backend);
        let error = failed_write(&store, &backend, replace).await;
        assert_eq!(
            error.authority_storage_error().unwrap().kind(),
            ErrorKind::Unexpected
        );
        assert!(error.authority_storage_error().unwrap().is_temporary());
        assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
        assert_eq!(backend.data.lock().unwrap().writes, 1);
    }
}

// A positive control proves the injected failure exposes transparent retries.
#[tokio::test]
async fn test_head_write_retry_detection_control() {
    for replace in [false, true] {
        let backend = Backend::default();
        let operator =
            ObjectStore::from_parts(OperationContext::default(), Arc::new(backend.clone())).layer(
                RetryLayer::new()
                    .with_max_times(1)
                    .with_min_delay(std::time::Duration::ZERO)
                    .with_max_delay(std::time::Duration::ZERO),
            );
        let store = HeadStore::new_for_test(operator, "cluster");
        let _ = failed_write(&store, &backend, replace).await;
        assert_eq!(backend.data.lock().unwrap().writes, 2);
    }
}

async fn failed_write(store: &HeadStore, backend: &Backend, replace: bool) -> crate::error::Error {
    let expected = if replace {
        store.create_initial_head().await.unwrap();
        Some(store.read_head().await.unwrap())
    } else {
        None
    };
    {
        let mut data = backend.data.lock().unwrap();
        data.writes = 0;
        data.fail = Some("write");
    }
    if let Some(expected) = expected {
        let next = expected.head().clone().with_next_write_seq().unwrap();
        store.replace_head(&expected, &next).await.unwrap_err()
    } else {
        store.create_initial_head().await.unwrap_err()
    }
}

#[test]
fn test_head_version_selection() {
    let mut b = Backend::default();
    b.capability = b.capability.with_write_with_if_version_match(true);
    let s = store(&b);
    let a = metadata_value(Some("a"), Some("v1"), true);
    let c = metadata_value(Some("b"), Some("v1"), true);
    assert!(s.same_version(&a, &c).unwrap());
    let etag = metadata_value(Some("a"), None, true);
    assert!(s.same_version(&a, &etag).is_err());
    b.capability = b.capability.with_write_with_if_version_match(false);
    assert!(!store(&b).same_version(&a, &c).unwrap());
    assert!(store(&b).same_version(&etag, &etag).unwrap());
    assert!(
        s.same_version(&metadata_value(None, None, true), &etag)
            .is_err()
    );
}

#[tokio::test]
async fn test_probe_conditional_writes() {
    for exists in [false, true] {
        let b = Backend::default();
        b.data.lock().unwrap().create_exists = exists;
        store(&b).probe_conditional_writes().await.unwrap();
        assert!(b.data.lock().unwrap().objects.is_empty());
    }
}

#[tokio::test]
async fn test_probe_rejects_ignored_conditions() {
    let b = Backend::default();
    b.data.lock().unwrap().ignore_conditions = true;
    assert!(store(&b).probe_conditional_writes().await.is_err());
    assert!(b.data.lock().unwrap().objects.is_empty());
}

#[tokio::test]
async fn test_probe_permissions() {
    for fail in ["plain", "list"] {
        let b = Backend::default();
        b.data.lock().unwrap().fail = Some(fail);
        assert!(store(&b).probe_conditional_writes().await.is_err());
        assert!(b.data.lock().unwrap().objects.is_empty());
    }
}

#[tokio::test]
async fn test_probe_cleanup() {
    let b = Backend::default();
    b.data.lock().unwrap().delete_fail = true;
    let e = store(&b).probe_conditional_writes().await.unwrap_err();
    assert_eq!(
        e.authority_storage_error().unwrap().kind(),
        ErrorKind::PermissionDenied
    );
    b.data.lock().unwrap().fail = Some("write");
    let e = store(&b).probe_conditional_writes().await.unwrap_err();
    assert_eq!(
        e.authority_storage_error().unwrap().kind(),
        ErrorKind::Unexpected
    );
    assert_eq!(b.data.lock().unwrap().deleted.len(), 2);
}

#[tokio::test]
async fn test_probe_path_isolation() {
    let b = Backend::default();
    let s = store(&b);
    s.create_initial_head().await.unwrap();
    let before = s.read_head().await.unwrap();
    s.probe_conditional_writes().await.unwrap();
    let after = s.read_head().await.unwrap();
    assert!(s.same_version(before.metadata(), after.metadata()).unwrap());
    let data = b.data.lock().unwrap();
    assert!(
        data.deleted
            .iter()
            .all(|p| p.starts_with("cluster/probes/") && p.ends_with(".json"))
    );
    assert_eq!(data.objects.len(), 1);
}

#[test]
fn test_backend_admission() {
    let mut b = Backend::default();
    assert!(store(&b).check_capabilities().is_ok());
    for scheme in ["gcs", "oss", "fs", "memory"] {
        b.scheme = scheme;
        assert!(store(&b).check_capabilities().is_err());
    }
    b.scheme = "azblob";
    assert!(store(&b).check_capabilities().is_ok());
    b.capability = b.capability.with_list(false);
    assert!(store(&b).check_capabilities().is_err());
}

#[tokio::test]
async fn test_head_read_coherent_metadata() {
    let b = Backend::default();
    let s = Arc::new(store(&b));
    s.create_initial_head().await.unwrap();
    let initial = s.read_head().await.unwrap();
    let opened = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    b.data.lock().unwrap().pause = Some((opened.clone(), release.clone()));
    let task = tokio::spawn({
        let s = s.clone();
        async move { s.read_head().await }
    });
    opened.notified().await;
    b.data.lock().unwrap().pause = None;
    let next = initial.head().clone().with_next_write_seq().unwrap();
    s.replace_head(&initial, &next).await.unwrap();
    release.notify_one();
    let observed = task.await.unwrap().unwrap();
    assert_eq!(observed.head(), initial.head());
    assert!(
        s.same_version(observed.metadata(), initial.metadata())
            .unwrap()
    );
    let current = s.read_head().await.unwrap();
    assert_eq!(current.head(), &next);
    assert!(
        !s.same_version(observed.metadata(), current.metadata())
            .unwrap()
    );
}

#[test]
fn test_head_empty_native_identity_rejected() {
    let mut backend = Backend::default();
    backend.capability = backend.capability.with_write_with_if_version_match(true);
    let metadata = metadata_value(Some("valid"), Some(""), true);
    assert!(store(&backend).same_version(&metadata, &metadata).is_err());
}

#[tokio::test]
async fn test_head_incomplete_metadata() {
    for missing_time in [false, true] {
        let backend = Backend::default();
        let store = store(&backend);
        store.create_initial_head().await.unwrap();
        {
            let mut data = backend.data.lock().unwrap();
            let (_, metadata) = data.objects.values_mut().next().unwrap();
            *metadata = if missing_time {
                metadata_value(Some("valid"), None, false)
            } else {
                metadata_value(None, None, true)
            };
        }
        assert!(store.read_head().await.is_err());
    }
}

#[tokio::test]
async fn test_head_state_namespace_binding() {
    let backend = Backend::default();
    let first = store(&backend);
    let other = store(&backend);
    first.create_initial_head().await.unwrap();
    let state = first.read_head().await.unwrap();
    assert!(other.replace_head(&state, state.head()).await.is_err());
    assert_eq!(backend.data.lock().unwrap().writes, 1);
}

fn metadata_value(etag: Option<&str>, version: Option<&str>, time: bool) -> Metadata {
    let mut builder = MetadataBuilder::file(0);
    if let Some(etag) = etag {
        builder.etag(etag);
    }
    if let Some(version) = version {
        builder.version(version);
    }
    if time {
        builder.last_modified(Timestamp::now());
    }
    builder.build()
}

#[tokio::test]
async fn test_head_native_version_replace() {
    let mut backend = Backend::default();
    backend.capability = backend.capability.with_write_with_if_version_match(true);
    let store = store(&backend);
    store.create_initial_head().await.unwrap();
    let old = store.read_head().await.unwrap();
    let next = old.head().clone().with_next_write_seq().unwrap();
    store.replace_head(&old, &next).await.unwrap();
    let current = store.read_head().await.unwrap();
    assert!(
        !store
            .same_version(old.metadata(), current.metadata())
            .unwrap()
    );
    assert_eq!(
        store
            .replace_head(&old, &next)
            .await
            .unwrap_err()
            .authority_storage_error()
            .unwrap()
            .kind(),
        ErrorKind::ConditionNotMatch
    );
}

#[tokio::test]
async fn test_probe_rejects_ignored_replace() {
    let backend = Backend::default();
    backend.data.lock().unwrap().ignore_replace = true;
    assert!(store(&backend).probe_conditional_writes().await.is_err());
    assert!(backend.data.lock().unwrap().objects.is_empty());
}

#[tokio::test]
async fn test_probe_metadata_cleanup() {
    let backend = Backend::default();
    backend.data.lock().unwrap().missing_metadata = true;
    assert!(store(&backend).probe_conditional_writes().await.is_err());
    let data = backend.data.lock().unwrap();
    assert!(data.objects.is_empty());
    assert_eq!(data.deleted.len(), 1);
}

#[test]
fn test_backend_required_capabilities() {
    for missing in 0..6 {
        let mut backend = Backend::default();
        backend.capability = match missing {
            0 => backend.capability.with_read(false),
            1 => backend.capability.with_write(false),
            2 => backend.capability.with_list(false),
            3 => backend.capability.with_delete(false),
            4 => backend.capability.with_write_with_if_not_exists(false),
            _ => backend.capability.with_write_with_if_match(false),
        };
        assert!(store(&backend).check_capabilities().is_err());
    }
}

#[tokio::test]
async fn test_probe_rejects_mutation_despite_conflict() {
    for mutation in [ConflictMutation::Body, ConflictMutation::Identity] {
        for create in [true, false] {
            for already_exists in [false, true] {
                let backend = Backend::default();
                {
                    let mut data = backend.data.lock().unwrap();
                    data.create_exists = already_exists;
                    if create {
                        data.conflict_create = Some(mutation);
                    } else {
                        data.conflict_replace = Some(mutation);
                    }
                }
                let error = store(&backend)
                    .probe_conditional_writes()
                    .await
                    .unwrap_err();
                assert!(
                    matches!(error, crate::error::Error::AuthorityProbe { .. }),
                    "{error:?}"
                );
                let data = backend.data.lock().unwrap();
                assert_eq!(data.corruptions, 1);
                assert_eq!(data.deleted.len(), 1);
                assert!(data.objects.is_empty());
            }
        }
    }
}

const INITIAL: &str =
    r#"{"format_version":1,"owner":null,"epoch":0,"lease_deadline_ms":0,"write_seq":0}"#;
const OWNED: &str = r#"{"format_version":1,"owner":{"addr":"127.0.0.1:3002","incarnation_id":"550e8400-e29b-41d4-a716-446655440000"},"epoch":1,"lease_deadline_ms":1794528010000,"write_seq":1}"#;

#[test]
fn test_head_v1_fixtures() {
    assert_eq!(
        AuthorityHead::decode(INITIAL.as_bytes()).unwrap(),
        AuthorityHead::initial()
    );
    for fixture in [INITIAL, OWNED] {
        let head = AuthorityHead::decode(fixture.as_bytes()).unwrap();
        assert_eq!(head.encode().unwrap(), fixture.trim_end().as_bytes());
    }
    let owner = AuthorityHead::decode(OWNED.as_bytes())
        .unwrap()
        .owner
        .unwrap();
    assert_eq!(owner.addr, "127.0.0.1:3002");
    assert_eq!(
        owner.incarnation_id.to_string(),
        "550e8400-e29b-41d4-a716-446655440000"
    );
    let identity = NodeIdentity::new(owner.addr.clone());
    assert_ne!(NodeIdentity::new(owner.addr), identity);
}

#[test]
fn test_head_v1_unknown_fields() {
    let mut value: serde_json::Value = serde_json::from_str(OWNED).unwrap();
    value["extra"] = true.into();
    value["owner"]["extra"] = 42.into();
    assert_eq!(
        AuthorityHead::decode(&serde_json::to_vec(&value).unwrap()).unwrap(),
        AuthorityHead::decode(OWNED.as_bytes()).unwrap()
    );
}

#[test]
fn test_head_required_owner() {
    assert!(AuthorityHead::decode(INITIAL.as_bytes()).is_ok());
    let mut value: serde_json::Value = serde_json::from_str(INITIAL).unwrap();
    value.as_object_mut().unwrap().remove("owner");
    assert!(AuthorityHead::decode(&serde_json::to_vec(&value).unwrap()).is_err());
}

#[test]
fn test_head_invalid_fields_and_version() {
    let value: serde_json::Value = serde_json::from_str(OWNED).unwrap();
    for field in [
        "format_version",
        "owner",
        "epoch",
        "lease_deadline_ms",
        "write_seq",
    ] {
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(AuthorityHead::decode(&serde_json::to_vec(&missing).unwrap()).is_err());
        let mut wrong = value.clone();
        wrong[field] = true.into();
        assert!(AuthorityHead::decode(&serde_json::to_vec(&wrong).unwrap()).is_err());
    }
    for field in ["addr", "incarnation_id"] {
        let mut missing = value.clone();
        missing["owner"].as_object_mut().unwrap().remove(field);
        assert!(AuthorityHead::decode(&serde_json::to_vec(&missing).unwrap()).is_err());
    }
    let mut invalid = value.clone();
    invalid["owner"]["incarnation_id"] = "invalid".into();
    assert!(AuthorityHead::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
    for unsupported in [0_u32, 3] {
        let mut unknown = value.clone();
        unknown["format_version"] = unsupported.into();
        assert!(matches!(
            AuthorityHead::decode(&serde_json::to_vec(&unknown).unwrap()),
            Err(crate::error::Error::AuthorityVersion { version, .. }) if version == unsupported
        ));
    }
    invalid = value;
    invalid["format_version"] = HEAD_FORMAT_VERSION_V2.into();
    assert!(matches!(
        AuthorityHead::decode(&serde_json::to_vec(&invalid).unwrap()),
        Err(crate::error::Error::AuthorityInvalidHead { .. })
    ));
    let mut head = AuthorityHead::initial();
    head.format_version = 3;
    assert!(matches!(
        head.encode(),
        Err(crate::error::Error::AuthorityVersion { version: 3, .. })
    ));
    assert!(AuthorityHead::decode(b"{").is_err());
}

#[test]
fn test_head_counter_overflow() {
    let head = AuthorityHead::initial();
    let next = head
        .clone()
        .with_next_epoch()
        .unwrap()
        .with_next_write_seq()
        .unwrap();
    assert_eq!((head.epoch(), head.write_seq()), (0, 0));
    assert_eq!((next.epoch(), next.write_seq()), (1, 1));
    for field in ["epoch", "write_seq"] {
        let mut value = serde_json::to_value(&head).unwrap();
        value[field] = u64::MAX.into();
        let max = AuthorityHead::decode(&serde_json::to_vec(&value).unwrap()).unwrap();
        let error = if field == "epoch" {
            max.clone().with_next_epoch().unwrap_err()
        } else {
            max.clone().with_next_write_seq().unwrap_err()
        };
        assert_eq!(error.status_code(), StatusCode::IllegalState);
        assert_eq!(serde_json::to_value(&max).unwrap()[field], u64::MAX);
    }
}

#[test]
fn test_authority_error_status_codes() {
    let mut unsupported = AuthorityHead::initial();
    unsupported.format_version = 3;
    assert_eq!(
        unsupported.encode().unwrap_err().status_code(),
        StatusCode::IllegalState
    );
    let mut incomplete_v2 = AuthorityHead::initial();
    incomplete_v2.format_version = HEAD_FORMAT_VERSION_V2;
    assert_eq!(
        incomplete_v2.encode().unwrap_err().status_code(),
        StatusCode::IllegalState
    );
    assert_eq!(
        crate::error::AuthorityHistoryConflictSnafu {
            reason: "conflicting batch"
        }
        .build()
        .status_code(),
        StatusCode::IllegalState
    );
    assert_eq!(
        AuthorityHead::decode(b"{").unwrap_err().status_code(),
        StatusCode::IllegalState
    );
    assert_eq!(
        crate::error::AuthorityProbeSnafu {
            reason: "ignored condition"
        }
        .build()
        .status_code(),
        StatusCode::Unsupported
    );
    assert_eq!(
        crate::error::AuthorityMetadataSnafu {
            reason: "missing timestamp"
        }
        .build()
        .status_code(),
        StatusCode::StorageUnavailable
    );
    assert_eq!(
        crate::error::AuthorityCapabilitySnafu {
            scheme: "gcs",
            reason: "pending qualification"
        }
        .build()
        .status_code(),
        StatusCode::Unsupported
    );
}

#[tokio::test]
async fn test_head_decode_error_context() {
    let backend = Backend::default();
    let store = store(&backend);
    store.create_initial_head().await.unwrap();
    for invalid in [b"{".as_slice(), br#"{"format_version":1}"#.as_slice()] {
        {
            let mut data = backend.data.lock().unwrap();
            let (body, metadata) = data.objects.values_mut().next().unwrap();
            *body = invalid.to_vec();
            let mut builder = metadata.clone().into_builder();
            builder.set_file(invalid.len() as u64);
            *metadata = builder.build();
        }
        let error = store.read_head().await.unwrap_err();
        assert_eq!(error.status_code(), StatusCode::IllegalState);
        assert!(error.to_string().contains("cluster/authority/head.json"));
        let mut source = std::error::Error::source(&error);
        let mut found = false;
        while let Some(cause) = source {
            if let Some(json) = cause.downcast_ref::<serde_json::Error>() {
                assert!(json.line() > 0);
                assert!(json.column() > 0);
                found = true;
            }
            source = cause.source();
        }
        assert!(found, "serde_json error source must be retained");
    }
}

#[test]
fn test_head_prefix_normalization() {
    let backend = Backend::default();
    for (prefix, head, probes) in [
        (
            "///cluster//nested/",
            "/cluster/nested/authority/head.json",
            "/cluster/nested/probes/",
        ),
        ("", "/authority/head.json", "/probes/"),
    ] {
        let store = HeadStore::new_for_test(
            ObjectStore::from_parts(OperationContext::default(), Arc::new(backend.clone())),
            prefix,
        );
        assert_eq!(store.head_path, head);
        assert_eq!(store.probe_prefix, probes);
    }
}

#[test]
fn test_backend_admission_diagnostics() {
    for (scheme, text) in [
        ("gcs", "generation"),
        ("oss", "PutObject"),
        ("fs", "atomic"),
        ("memory", "atomic"),
    ] {
        let backend = Backend {
            scheme,
            ..Default::default()
        };
        let error = store(&backend).check_capabilities().unwrap_err();
        match error {
            crate::error::Error::AuthorityCapability {
                scheme: actual,
                reason,
                ..
            } => {
                assert_eq!(actual, scheme);
                assert!(reason.contains(text), "{reason}");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }
}

#[tokio::test]
async fn test_head_write_success_does_not_require_readback() {
    let backend = Backend::default();
    let store = store(&backend);
    backend.data.lock().unwrap().missing_metadata = true;
    store.create_initial_head().await.unwrap();
    assert!(store.read_head().await.is_err());
    backend.data.lock().unwrap().missing_metadata = false;
    let expected = store.read_head().await.unwrap();
    backend.data.lock().unwrap().missing_metadata = true;
    store
        .replace_head(
            &expected,
            &expected.head().clone().with_next_write_seq().unwrap(),
        )
        .await
        .unwrap();
    assert!(store.read_head().await.is_err());
}

const V2_EMPTY_FIXTURE: &[u8] =
    include_bytes!("../../../../../../tests/compatibility/meta/authority_head/v2_empty.json");
const V2_PUBLISHED_FIXTURE: &[u8] =
    include_bytes!("../../../../../../tests/compatibility/meta/authority_head/v2_published.json");

fn v1_unowned(epoch: u64, write_seq: u64) -> AuthorityHead {
    let raw = format!(
        r#"{{"format_version":1,"owner":null,"epoch":{epoch},"lease_deadline_ms":0,"write_seq":{write_seq}}}"#
    );
    AuthorityHead::decode(raw.as_bytes()).unwrap()
}

fn v2_owned(epoch: u64, write_seq: u64) -> AuthorityHead {
    let mut head = v1_unowned(epoch, write_seq - 1).upgrade_to_v2().unwrap();
    head.owner = AuthorityHead::decode(V2_PUBLISHED_FIXTURE).unwrap().owner;
    head
}

#[test]
fn test_head_v2_fixtures() {
    let empty = AuthorityHead::decode(V2_EMPTY_FIXTURE).unwrap();
    assert_eq!(empty, AuthorityHead::initial().upgrade_to_v2().unwrap());
    assert_eq!(empty.commit_tail(), Some(&CommitTail::empty()));
    assert_eq!(empty.encode().unwrap(), V2_EMPTY_FIXTURE);

    let published = AuthorityHead::decode(V2_PUBLISHED_FIXTURE).unwrap();
    assert_eq!((published.epoch(), published.write_seq()), (7, 19));
    assert_eq!(
        published.commit_tail(),
        Some(&sample_tail(1, 7, 296, SAMPLE_SHA256))
    );
    assert_eq!(published.encode().unwrap(), V2_PUBLISHED_FIXTURE);
    let pretty = serde_json::to_vec_pretty(&published).unwrap();
    assert_eq!(AuthorityHead::decode(&pretty).unwrap(), published);
}

#[test]
fn test_head_v2_invalid_payloads() {
    use serde_json::{Value, json};

    let v1: Value = serde_json::from_str(INITIAL).unwrap();
    let empty: Value = serde_json::from_slice(V2_EMPTY_FIXTURE).unwrap();
    let published: Value = serde_json::from_slice(V2_PUBLISHED_FIXTURE).unwrap();
    let set = |base: &Value, pointer: &str, val: Value| {
        let mut out = base.clone();
        *out.pointer_mut(pointer).unwrap() = val;
        out
    };
    let assert_illegal = |value: &Value| {
        let err = AuthorityHead::decode(&serde_json::to_vec(value).unwrap()).unwrap_err();
        assert_eq!(err.status_code(), StatusCode::IllegalState, "{value}");
    };

    for base in [&empty, &published] {
        for field in ["owner", "committed_sequence", "last_batch"] {
            let mut missing = base.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert_illegal(&missing);
        }
    }
    for field in ["sequence", "epoch", "length", "sha256"] {
        let mut missing = published.clone();
        missing["last_batch"].as_object_mut().unwrap().remove(field);
        assert_illegal(&missing);
        let ptr = format!("/last_batch/{field}");
        assert_illegal(&set(&published, &ptr, Value::Null));
        assert_illegal(&set(&published, &ptr, json!(true)));
    }

    let mut v1_with_seq = v1.clone();
    v1_with_seq["committed_sequence"] = json!(0);
    let mut v1_with_batch = v1;
    v1_with_batch["last_batch"] = Value::Null;
    let zero_both = set(
        &set(&published, "/committed_sequence", json!(0)),
        "/last_batch/sequence",
        json!(0),
    );
    for invalid in [
        v1_with_seq,
        v1_with_batch,
        set(&empty, "/committed_sequence", Value::Null),
        set(&empty, "/committed_sequence", json!("0")),
        set(&empty, "/last_batch", json!(0)),
        set(&empty, "/committed_sequence", json!(1)),
        set(&published, "/committed_sequence", json!(0)),
        zero_both,
        set(&published, "/committed_sequence", json!(2)),
        set(&published, "/last_batch/epoch", json!(0)),
        set(&published, "/last_batch/epoch", json!(8)),
        set(&published, "/last_batch/length", json!(0)),
        set(&published, "/last_batch/sha256", json!("104c")),
        set(
            &published,
            "/last_batch/sha256",
            json!(format!("{SAMPLE_SHA256}0")),
        ),
        set(&published, "/last_batch/sha256", json!("g".repeat(64))),
        set(
            &published,
            "/last_batch/sha256",
            json!(SAMPLE_SHA256.to_ascii_uppercase()),
        ),
    ] {
        assert_illegal(&invalid);
    }

    let mut tampered = AuthorityHead::decode(V2_PUBLISHED_FIXTURE).unwrap();
    tampered.format_version = HEAD_FORMAT_VERSION;
    assert_eq!(
        tampered.encode().unwrap_err().status_code(),
        StatusCode::IllegalState
    );
}

#[test]
fn test_head_commit_history_progression() {
    let v2 = |epoch, writes, seq, batch_epoch| {
        v2_owned(epoch, writes)
            .with_commit_tail_for_test(sample_tail(seq, batch_epoch, 296, SAMPLE_SHA256))
            .unwrap()
    };
    let unowned = |mut head: AuthorityHead| {
        head.owner = None;
        head
    };
    let owned = v2(7, 20, 10, 5);
    let resigned = unowned(owned.clone());
    let v1 = v1_unowned(7, 20);
    let mut owned_v1 = v1.clone();
    owned_v1.owner = owned.owner.clone();

    for (earlier, later) in [
        (owned.clone(), owned.clone()),
        (owned.clone(), unowned(v2(7, 21, 10, 5))),
        (resigned.clone(), v2(9, 22, 10, 5)),
        (v2_owned(7, 20), v2(7, 21, 1, 7)),
        (owned.clone(), v2(7, 21, 11, 7)),
        (owned.clone(), unowned(v2(7, 22, 11, 7))),
        (resigned.clone(), v2(8, 22, 11, 8)),
        (owned.clone(), v2(7, 25, 13, 7)),
        (owned.clone(), v2(9, 25, 13, 8)),
        (v1.clone(), v1.upgrade_to_v2().unwrap()),
        (v1.clone(), v2(8, 23, 1, 8)),
        (owned_v1.clone(), v2(9, 27, 3, 8)),
        (v2(7, u64::MAX - 1, 10, 5), v2(7, u64::MAX, 11, 7)),
    ] {
        earlier
            .check_commit_history(&later)
            .unwrap_or_else(|reason| panic!("{earlier:?} -> {later:?}: {reason}"));
    }

    let conflicting = v2_owned(8, 21)
        .with_commit_tail_for_test(sample_tail(10, 5, 296, ALT_SHA256))
        .unwrap();
    for (earlier, later) in [
        (owned.clone(), v2(7, 21, 11, 6)),
        (v2_owned(7, 20), v2(7, 21, 1, 6)),
        (resigned, unowned(v2(7, 21, 11, 7))),
        (unowned(v2_owned(7, 20)), unowned(v2(7, 21, 1, 7))),
        (v1.clone(), v2(8, 23, 1, 7)),
        (owned_v1, v2(8, 24, 1, 7)),
        (owned.clone(), v2(8, 22, 9, 7)),
        (owned.clone(), v2_owned(8, 21)),
        (owned.clone(), conflicting),
        (v2_owned(7, 20), v1_unowned(8, 22)),
        // Equal write_seq cannot conceal a commit or even an empty format upgrade.
        (owned.clone(), v2(7, 20, 11, 7)),
        (v1.clone(), unowned(v2_owned(7, 20))),
        // Commits, takeovers and upgrades cannot share a write.
        (owned.clone(), v2(7, 21, 12, 7)),
        (owned.clone(), v2(8, 21, 11, 8)),
        (owned.clone(), v2(9, 24, 13, 9)),
        (owned, v2(9, 21, 10, 5)),
        (v1, v2(8, 22, 1, 8)),
        (AuthorityHead::initial(), v2(1, u64::MAX, u64::MAX, 1)),
        (v1_unowned(u64::MAX, 20), v2(u64::MAX, 23, 1, u64::MAX)),
        (
            unowned(v2_owned(u64::MAX, 20)),
            v2(u64::MAX, 22, 1, u64::MAX),
        ),
    ] {
        assert!(
            earlier.check_commit_history(&later).is_err(),
            "{earlier:?} -> {later:?}"
        );
    }
}

async fn put_raw_head(store: &HeadStore, head: &AuthorityHead) -> AuthorityState {
    store
        .operator
        .write(&store.head_path, head.encode().unwrap())
        .await
        .unwrap();
    store.read_head().await.unwrap()
}

#[tokio::test]
async fn test_head_explicit_upgrade_to_v2() {
    let backend = Backend::default();
    let store = super::test_util::store(&backend);
    let other_store = super::test_util::store(&backend);

    let owned_state = put_raw_head(&store, &AuthorityHead::decode(OWNED.as_bytes()).unwrap()).await;
    let writes_before = backend.data.lock().unwrap().writes;
    assert!(matches!(
        store.upgrade_head_to_v2(&owned_state).await,
        Err(crate::error::Error::AuthorityRejected { .. })
    ));
    assert_eq!(backend.data.lock().unwrap().writes, writes_before);

    let overflow_state = put_raw_head(&store, &v1_unowned(u64::MAX, u64::MAX)).await;
    assert!(matches!(
        store.upgrade_head_to_v2(&overflow_state).await,
        Err(crate::error::Error::AuthorityOverflow {
            counter: "write_seq",
            ..
        })
    ));

    let ready_state = put_raw_head(&store, &v1_unowned(3, 5)).await;
    let writes_before = backend.data.lock().unwrap().writes;
    assert!(other_store.upgrade_head_to_v2(&ready_state).await.is_err());
    assert_eq!(backend.data.lock().unwrap().writes, writes_before);

    backend.data.lock().unwrap().fail = Some("write");
    let unknown = store.upgrade_head_to_v2(&ready_state).await.unwrap_err();
    assert_eq!(unknown.retry_hint(), RetryHint::NonRetryable);
    assert_eq!(backend.data.lock().unwrap().writes, writes_before + 1);
    backend.data.lock().unwrap().fail = None;

    backend.data.lock().unwrap().write_barrier = Some(Arc::new(tokio::sync::Barrier::new(2)));
    let (left, right) = tokio::join!(
        store.upgrade_head_to_v2(&ready_state),
        store.upgrade_head_to_v2(&ready_state),
    );
    backend.data.lock().unwrap().write_barrier = None;
    let loser = left
        .err()
        .xor(right.err())
        .expect("expected one upgrade winner");
    assert_eq!(
        loser.authority_storage_error().unwrap().kind(),
        ErrorKind::ConditionNotMatch
    );

    let upgraded = store.read_head().await.unwrap();
    assert_eq!(upgraded.head().format_version, HEAD_FORMAT_VERSION_V2);
    assert!(upgraded.head().owner.is_none());
    assert_eq!(
        (upgraded.head().epoch(), upgraded.head().write_seq()),
        (3, 6)
    );
    assert_eq!(upgraded.head().commit_tail(), Some(&CommitTail::empty()));
    assert!(
        !store
            .same_version(ready_state.metadata(), upgraded.metadata())
            .unwrap()
    );

    let stale = store.upgrade_head_to_v2(&ready_state).await.unwrap_err();
    assert_eq!(
        stale.authority_storage_error().unwrap().kind(),
        ErrorKind::ConditionNotMatch
    );
    assert!(matches!(
        store.upgrade_head_to_v2(&upgraded).await,
        Err(crate::error::Error::AuthorityRejected { .. })
    ));
}

#[tokio::test]
async fn test_head_replace_forbids_format_or_tail_changes() {
    let backend = Backend::default();
    let store = super::test_util::store(&backend);
    let empty_v2 = v2_owned(7, 18);
    let published_head = AuthorityHead::decode(V2_PUBLISHED_FIXTURE).unwrap();

    let v1 = put_raw_head(&store, &AuthorityHead::initial()).await;
    assert!(store.replace_head(&v1, &empty_v2).await.is_err());
    assert_eq!(backend.data.lock().unwrap().writes, 1);

    let empty_state = put_raw_head(&store, &empty_v2).await;
    assert!(store.replace_head(&empty_state, v1.head()).await.is_err());
    assert!(
        store
            .replace_head(&empty_state, &published_head)
            .await
            .is_err()
    );
    assert_eq!(backend.data.lock().unwrap().writes, 2);

    let published = put_raw_head(&store, &published_head).await;
    assert!(store.replace_head(&published, v1.head()).await.is_err());
    for tail in [
        CommitTail::empty(),
        sample_tail(1, 7, 512, SAMPLE_SHA256),
        sample_tail(2, 7, 296, SAMPLE_SHA256),
    ] {
        let next = published_head
            .clone()
            .with_next_write_seq()
            .unwrap()
            .with_commit_tail_for_test(tail)
            .unwrap();
        assert!(store.replace_head(&published, &next).await.is_err());
    }
    assert_eq!(backend.data.lock().unwrap().writes, 3);
}
