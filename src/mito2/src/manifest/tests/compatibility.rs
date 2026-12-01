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

use serde_json::json;

use crate::manifest::action::{
    RegionCheckpoint, RegionManifest, RegionMetaAction, RegionMetaActionList,
};
use crate::sst::file::{FileMeta, RowSequenceProvenance};

const EDIT: &str =
    include_str!("../../../../../tests/compatibility/manifest/table_compaction/legacy-edit.json");
const MANIFEST: &str = include_str!(
    "../../../../../tests/compatibility/manifest/table_compaction/legacy-manifest.json"
);

#[test]
fn test_file_only_manifest_compatibility() {
    let mut json: serde_json::Value = serde_json::from_str(EDIT).unwrap();
    json["actions"][0]["Edit"]["future_core_option"] = json!(true);
    let actions = RegionMetaActionList::decode(&serde_json::to_vec(&json).unwrap()).unwrap();
    let RegionMetaAction::Edit(edit) = &actions.actions[0] else {
        panic!("expected edit")
    };
    assert_eq!(
        vec![0, 1],
        edit.files_to_add
            .iter()
            .map(|f| f.level)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        vec![7, 8],
        edit.files_to_add
            .iter()
            .map(|f| f.sequence.unwrap().get())
            .collect::<Vec<_>>()
    );
    assert_eq!(Some(8), edit.committed_sequence);
    let encoded = String::from_utf8(actions.encode().unwrap()).unwrap();
    assert!(!encoded.contains("table_compaction") && !encoded.contains("extensions"));
    let mut manifest: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
    manifest["future_core_option"] = json!(true);
    let checkpoint = json!({"last_version":12,"compacted_actions":1,"checkpoint":manifest});
    let decoded = RegionCheckpoint::decode(&serde_json::to_vec(&checkpoint).unwrap()).unwrap();
    let manifest = decoded.checkpoint.as_ref().unwrap();
    assert_eq!(12, manifest.manifest_version);
    assert_eq!(5, manifest.flushed_entry_id);
    assert_eq!(8, manifest.flushed_sequence);
    let encoded = String::from_utf8(decoded.encode().unwrap()).unwrap();
    assert!(!encoded.contains("table_compaction") && !encoded.contains("extensions"));
    for level in [0, 1, 2, 3, 255] {
        let mut file = serde_json::to_value(&edit.files_to_add[0]).unwrap();
        file["level"] = level.into();
        assert_eq!(
            crate::sst::file::is_supported_level(level),
            serde_json::from_value::<FileMeta>(file).is_ok(),
            "level {level}"
        );
    }
}

#[test]
fn test_decoded_row_group_size_is_optional_in_manifests() {
    let actions = RegionMetaActionList::decode(EDIT.as_bytes()).unwrap();
    let RegionMetaAction::Edit(edit) = &actions.actions[0] else {
        panic!("expected edit")
    };
    // Files written before the field read as unknown, and stay byte-identical when re-encoded.
    let legacy = &edit.files_to_add[0];
    assert_eq!(0, legacy.max_row_group_decoded_size);
    let encoded = serde_json::to_value(legacy).unwrap();
    assert!(encoded.get("max_row_group_decoded_size").is_none());

    let file = FileMeta {
        max_row_group_decoded_size: 128 << 20,
        ..legacy.clone()
    };
    let encoded = serde_json::to_value(&file).unwrap();
    assert_eq!(json!(128 << 20), encoded["max_row_group_decoded_size"]);
    assert_eq!(file, serde_json::from_value::<FileMeta>(encoded).unwrap());
}

#[test]
fn test_file_meta_dedup_marker_trust_is_optional() {
    let actions = RegionMetaActionList::decode(EDIT.as_bytes()).unwrap();
    let RegionMetaAction::Edit(edit) = &actions.actions[0] else {
        panic!("expected edit");
    };
    let legacy = &edit.files_to_add[0];
    assert!(!legacy.dedup_marker_trusted);
    assert!(
        serde_json::to_value(legacy)
            .unwrap()
            .get("dedup_marker_trusted")
            .is_none()
    );

    let trusted = FileMeta {
        dedup_marker_trusted: true,
        ..legacy.clone()
    };
    assert_ne!(legacy, &trusted);
    let encoded = serde_json::to_value(&trusted).unwrap();
    assert_eq!(json!(true), encoded["dedup_marker_trusted"]);
    assert_eq!(
        trusted,
        serde_json::from_value::<FileMeta>(encoded).unwrap()
    );
}

#[test]
fn test_file_meta_row_sequence_provenance_is_optional() {
    let actions = RegionMetaActionList::decode(EDIT.as_bytes()).unwrap();
    let RegionMetaAction::Edit(edit) = &actions.actions[0] else {
        panic!("expected edit");
    };
    // Files written before the statement read as unproved and stay byte-identical.
    let legacy = &edit.files_to_add[0];
    assert!(legacy.row_sequence_provenance.is_none());
    assert!(!legacy.has_original_row_sequences());
    assert!(
        serde_json::to_value(legacy)
            .unwrap()
            .get("row_sequence_provenance")
            .is_none()
    );

    let original = FileMeta {
        row_sequence_provenance: Some(RowSequenceProvenance::original(
            legacy.region_id,
            legacy.file_id,
        )),
        ..legacy.clone()
    };
    assert!(original.has_original_row_sequences());
    let encoded = serde_json::to_value(&original).unwrap();
    assert_eq!(
        json!(format!(
            "original:{}/{}",
            legacy.region_id.as_u64(),
            legacy.file_id
        )),
        encoded["row_sequence_provenance"]
    );
    assert_eq!(
        original,
        serde_json::from_value::<FileMeta>(encoded).unwrap()
    );

    // An unrecognized fact from a newer producer is unproved rather than unreadable.
    let mut unknown = serde_json::to_value(&original).unwrap();
    unknown["row_sequence_provenance"] = json!("rewritten:1/2");
    assert!(
        !serde_json::from_value::<FileMeta>(unknown)
            .unwrap()
            .has_original_row_sequences()
    );
}

/// The substitution bound is optional in a manifest, and a stated one survives the round
/// trip, including the zero sentinel. An older reader's grammar only accepts the
/// `original:` spelling, so it reads a bound as unproved instead of as an original file.
#[test]
fn test_file_meta_substituted_cut_is_optional() {
    let actions = RegionMetaActionList::decode(EDIT.as_bytes()).unwrap();
    let RegionMetaAction::Edit(edit) = &actions.actions[0] else {
        panic!("expected edit");
    };
    let legacy = &edit.files_to_add[0];
    assert_eq!(None, legacy.row_sequence_provenance);
    assert!(
        serde_json::to_value(legacy)
            .unwrap()
            .get("row_sequence_provenance")
            .is_none()
    );

    for cut in [0, 7] {
        let stated = FileMeta {
            row_sequence_provenance: Some(RowSequenceProvenance::substituted_up_to(
                legacy.region_id,
                legacy.file_id,
                cut,
            )),
            ..legacy.clone()
        };
        assert_ne!(legacy, &stated);
        // A bound is never the affirmative statement, so a physical read stays closed.
        assert!(!stated.has_original_row_sequences());
        let encoded = serde_json::to_value(&stated).unwrap();
        let token = format!(
            "substituted:{}/{}/{cut}",
            legacy.region_id.as_u64(),
            legacy.file_id
        );
        assert_eq!(json!(token), encoded["row_sequence_provenance"]);
        assert!(!token.starts_with("original:"));
        assert_eq!(stated, serde_json::from_value::<FileMeta>(encoded).unwrap());
    }
}

#[rstest::rstest]
#[case("table_compaction")]
#[case("extensions")]
#[test]
fn test_staging_manifest_prototype_state_is_rejected(#[case] field: &str) {
    // Staging blobs are parsed as standalone manifests, so they need the same gate
    // as checkpoints and deltas instead of silently dropping recovery evidence.
    assert!(RegionManifest::decode(MANIFEST.as_bytes()).is_ok());
    let mut manifest: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
    manifest[field] = json!({"legacy_state": true});
    assert!(matches!(
        RegionManifest::decode(&serde_json::to_vec(&manifest).unwrap()),
        Err(crate::error::Error::UnsupportedOperation { .. })
    ));
}

#[rstest::rstest]
#[case("table_compaction")]
#[case("extensions")]
#[test]
fn test_prototype_task_state_is_not_silently_discarded(#[case] field: &str) {
    let mut actions: serde_json::Value = serde_json::from_str(EDIT).unwrap();
    actions["actions"][0]["Edit"][field] = json!({"legacy_state":true});
    assert!(matches!(
        RegionMetaActionList::decode(&serde_json::to_vec(&actions).unwrap()),
        Err(crate::error::Error::UnsupportedOperation { .. })
    ));
    let mut manifest: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
    manifest[field] = json!({"legacy_state":true});
    let checkpoint = json!({"last_version":12,"compacted_actions":1,"checkpoint":manifest});
    assert!(matches!(
        RegionCheckpoint::decode(&serde_json::to_vec(&checkpoint).unwrap()),
        Err(crate::error::Error::UnsupportedOperation { .. })
    ));
}
