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
use crate::election::object_store::head::CommitTail;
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
    include_str!("../../../../../../tests/compatibility/meta/authority_head/v1_empty.json");
const PUBLISHED: &str =
    include_str!("../../../../../../tests/compatibility/meta/authority_head/v1_published.json");
const OWNED: &str = r#"{"format_version":1,"owner":{"addr":"127.0.0.1:3002","incarnation_id":"550e8400-e29b-41d4-a716-446655440000"},"epoch":1,"lease_deadline_ms":1794528010000,"write_seq":1,"committed_sequence":0,"last_batch":null}"#;

#[test]
fn test_head_v1_fixtures() {
    assert_eq!(
        AuthorityHead::decode(INITIAL.as_bytes()).unwrap(),
        AuthorityHead::initial()
    );
    let published = AuthorityHead::decode(PUBLISHED.as_bytes()).unwrap();
    assert_eq!((published.epoch(), published.write_seq()), (7, 19));
    assert_eq!(
        published.commit_tail(),
        &sample_tail(1, 7, 296, SAMPLE_SHA256)
    );
    for fixture in [INITIAL, OWNED, PUBLISHED] {
        let head = AuthorityHead::decode(fixture.as_bytes()).unwrap();
        assert_eq!(head.encode().unwrap(), fixture.as_bytes());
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
fn test_head_rejects_legacy_payload() {
    let legacy =
        br#"{"format_version":1,"owner":null,"epoch":0,"lease_deadline_ms":0,"write_seq":0}"#;
    assert!(AuthorityHead::decode(legacy).is_err());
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
        "committed_sequence",
        "last_batch",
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
    for unsupported in [0_u32, 2] {
        let mut unknown = value.clone();
        unknown["format_version"] = unsupported.into();
        assert!(matches!(
            AuthorityHead::decode(&serde_json::to_vec(&unknown).unwrap()),
            Err(crate::error::Error::AuthorityVersion { version, .. }) if version == unsupported
        ));
    }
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
    for (counter, max) in [
        ("epoch", owned_head(u64::MAX, u64::MAX)),
        ("write_seq", owned_head(1, u64::MAX)),
    ] {
        assert_eq!(AuthorityHead::decode(&max.encode().unwrap()).unwrap(), max);
        let error = if counter == "epoch" {
            max.clone().with_next_epoch().unwrap_err()
        } else {
            max.clone().with_next_write_seq().unwrap_err()
        };
        assert!(matches!(
            error,
            crate::error::Error::AuthorityOverflow {
                counter: actual,
                ..
            } if actual == counter
        ));
        assert_eq!(error.status_code(), StatusCode::IllegalState);
        assert_eq!(serde_json::to_value(&max).unwrap()[counter], u64::MAX);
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

#[test]
fn test_head_invalid_commit_tail() {
    use serde_json::{Value, json};

    let empty: Value = serde_json::from_str(INITIAL).unwrap();
    let published: Value = serde_json::from_str(PUBLISHED).unwrap();
    let set = |base: &Value, pointer: &str, val: Value| {
        let mut out = base.clone();
        *out.pointer_mut(pointer).unwrap() = val;
        out
    };
    let assert_illegal = |value: &Value| {
        let err = AuthorityHead::decode(&serde_json::to_vec(value).unwrap()).unwrap_err();
        assert_eq!(err.status_code(), StatusCode::IllegalState, "{value}");
    };

    for field in ["sequence", "epoch", "length", "sha256"] {
        let mut missing = published.clone();
        missing["last_batch"].as_object_mut().unwrap().remove(field);
        assert_illegal(&missing);
        let ptr = format!("/last_batch/{field}");
        assert_illegal(&set(&published, &ptr, Value::Null));
        assert_illegal(&set(&published, &ptr, json!(true)));
    }

    let zero_both = set(
        &set(&published, "/committed_sequence", json!(0)),
        "/last_batch/sequence",
        json!(0),
    );
    for invalid in [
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
}

#[test]
fn test_head_minimum_writes() {
    for (owned, epoch, writes, commits, valid) in [
        (false, 0, 0, 0, true),
        (false, 0, 1, 0, true),
        (true, 1, 1, 0, true),
        (false, 1, 2, 0, true),
        (true, 1, 2, 1, true),
        (false, 1, 3, 1, true),
        (true, 7, 17, 10, true),
        (false, 7, 18, 10, true),
        (true, 7, 20, 10, true),
        (false, 7, 20, 10, true),
        (true, u64::MAX, u64::MAX, 0, true),
        (false, u64::MAX - 1, u64::MAX, 0, true),
        (true, 1, u64::MAX, u64::MAX - 1, true),
        (false, 1, u64::MAX, u64::MAX - 2, true),
        (false, 1, 1, 0, false),
        (false, 1, 2, 1, false),
        (true, 1, 2, 2, false),
        (false, 7, 17, 10, false),
        (false, u64::MAX, u64::MAX, 0, false),
        (false, 1, u64::MAX, u64::MAX - 1, false),
        (true, 7, 20, 100, false),
        (true, 1, 0, 0, false),
        (true, 7, 6, 0, false),
        (true, 7, 16, 10, false),
        (true, u64::MAX, u64::MAX, 1, false),
        (true, 1, u64::MAX, u64::MAX, false),
    ] {
        let mut value: serde_json::Value =
            serde_json::from_str(if commits > 0 { PUBLISHED } else { OWNED }).unwrap();
        if !owned {
            value["owner"] = serde_json::Value::Null;
            value["lease_deadline_ms"] = 0.into();
        }
        value["epoch"] = epoch.into();
        value["write_seq"] = writes.into();
        if commits > 0 {
            value["committed_sequence"] = commits.into();
            value["last_batch"]["sequence"] = commits.into();
            value["last_batch"]["epoch"] = epoch.into();
        }
        let decoded = AuthorityHead::decode(&serde_json::to_vec(&value).unwrap());
        if valid {
            assert_eq!(serde_json::to_value(decoded.unwrap()).unwrap(), value);
        } else {
            assert!(
                matches!(
                    decoded,
                    Err(crate::error::Error::AuthorityHistoryConflict { .. })
                ),
                "{value}: {decoded:?}"
            );
            assert!(serde_json::from_value::<AuthorityHead>(value).is_err());
        }
    }

    let missing_takeover_write = AuthorityHead::initial().with_next_epoch().unwrap();
    let missing_resign_write = missing_takeover_write
        .clone()
        .with_next_write_seq()
        .unwrap();
    for invalid in [missing_takeover_write, missing_resign_write] {
        assert!(matches!(
            invalid.encode(),
            Err(crate::error::Error::AuthorityHistoryConflict { .. })
        ));
        assert!(serde_json::to_value(invalid).is_err());
    }
}

fn owned_head(epoch: u64, write_seq: u64) -> AuthorityHead {
    let mut head: serde_json::Value = serde_json::from_str(OWNED).unwrap();
    head["epoch"] = epoch.into();
    head["write_seq"] = write_seq.into();
    serde_json::from_value(head).unwrap()
}

#[test]
fn test_head_commit_history_progression() {
    let committed = |epoch, writes, sequence, batch_epoch| {
        owned_head(epoch, writes)
            .with_commit_tail_for_test(sample_tail(sequence, batch_epoch, 296, SAMPLE_SHA256))
            .unwrap()
    };
    let unowned = |mut head: AuthorityHead| {
        head.owner = None;
        head
    };
    let owned = committed(7, 20, 10, 5);
    let resigned = unowned(owned.clone());

    for (earlier, later) in [
        (owned.clone(), owned.clone()),
        (AuthorityHead::initial(), committed(1, 2, 1, 1)),
        (owned.clone(), committed(7, 21, 10, 5)),
        (owned.clone(), unowned(committed(7, 21, 10, 5))),
        (resigned.clone(), committed(8, 21, 10, 5)),
        (resigned.clone(), unowned(committed(8, 22, 10, 5))),
        (resigned.clone(), committed(9, 22, 10, 5)),
        (owned_head(7, 20), committed(7, 21, 1, 7)),
        (owned.clone(), committed(7, 21, 11, 7)),
        (owned.clone(), unowned(committed(7, 22, 11, 7))),
        (resigned.clone(), committed(8, 22, 11, 8)),
        (owned.clone(), committed(7, 25, 13, 7)),
        (owned.clone(), committed(9, 25, 13, 8)),
        (
            committed(7, u64::MAX - 1, 10, 5),
            committed(7, u64::MAX, 11, 7),
        ),
    ] {
        earlier
            .check_commit_history(&later)
            .unwrap_or_else(|reason| panic!("{earlier:?} -> {later:?}: {reason}"));
    }

    let mut moved = committed(7, 21, 10, 5);
    moved.owner.as_mut().unwrap().addr = "other".into();
    let conflicting = owned_head(8, 21)
        .with_commit_tail_for_test(sample_tail(10, 5, 296, ALT_SHA256))
        .unwrap();
    for (earlier, later) in [
        // A commit or takeover cannot share a write with resignation.
        (owned.clone(), unowned(committed(7, 21, 11, 7))),
        (resigned.clone(), unowned(committed(8, 21, 10, 5))),
        (owned.clone(), unowned(committed(8, 22, 11, 8))),
        (owned.clone(), moved),
        (resigned.clone(), committed(7, 21, 10, 5)),
        (owned.clone(), committed(7, 21, 11, 6)),
        (owned_head(7, 20), committed(7, 21, 1, 6)),
        (resigned, unowned(committed(7, 21, 11, 7))),
        (unowned(owned_head(7, 20)), unowned(committed(7, 21, 1, 7))),
        (owned.clone(), committed(8, 22, 9, 7)),
        (owned.clone(), owned_head(8, 21)),
        (owned.clone(), conflicting),
        // Equal write_seq cannot conceal a commit.
        (owned.clone(), committed(7, 20, 11, 7)),
        // Commits and takeovers cannot share a write.
        (owned.clone(), committed(7, 21, 12, 7)),
        (owned.clone(), committed(8, 21, 11, 8)),
        (owned.clone(), committed(9, 24, 13, 9)),
        (owned, committed(9, 21, 10, 5)),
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
async fn test_head_replace_forbids_tail_changes() {
    let backend = Backend::default();
    let store = store(&backend);
    let empty = put_raw_head(&store, &owned_head(7, 18)).await;
    let published_head = AuthorityHead::decode(PUBLISHED.as_bytes()).unwrap();
    assert!(store.replace_head(&empty, &published_head).await.is_err());
    assert_eq!(backend.data.lock().unwrap().writes, 1);

    let published = put_raw_head(&store, &published_head).await;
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
    assert_eq!(backend.data.lock().unwrap().writes, 2);
}
