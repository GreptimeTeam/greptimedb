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
use store_api::storage::RegionId;

use crate::manifest::action::{RegionCheckpoint, RegionMetaAction, RegionMetaActionList};
use crate::sst::file::FileMeta;

const EDIT: &str =
    include_str!("../../../../../tests/compatibility/manifest/region_edit/legacy-edit.json");
const MANIFEST: &str =
    include_str!("../../../../../tests/compatibility/manifest/region_edit/legacy-manifest.json");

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
    let mut manifest: serde_json::Value = serde_json::from_str(MANIFEST).unwrap();
    manifest["future_core_option"] = json!(true);
    let checkpoint = json!({"last_version":12,"compacted_actions":1,"checkpoint":manifest});
    let decoded = RegionCheckpoint::decode(&serde_json::to_vec(&checkpoint).unwrap()).unwrap();
    let manifest = decoded.checkpoint.as_ref().unwrap();
    assert_eq!(12, manifest.manifest_version);
    assert_eq!(5, manifest.flushed_entry_id);
    assert_eq!(8, manifest.flushed_sequence);
    for (level, supported) in [(0, true), (1, true), (2, false), (3, false), (255, false)] {
        let mut file = serde_json::to_value(&edit.files_to_add[0]).unwrap();
        file["level"] = level.into();
        assert_eq!(
            supported,
            serde_json::from_value::<FileMeta>(file).is_ok(),
            "level {level}"
        );
    }
}

#[test]
fn test_private_split_sequence_domain_compatibility() {
    let target = RegionId::new(1, 2);
    let legacy = RegionMetaActionList::decode(EDIT.as_bytes()).unwrap();
    let RegionMetaAction::Edit(edit) = &legacy.actions[0] else {
        panic!("expected edit");
    };
    let legacy_file = &edit.files_to_add[0];
    assert!(!legacy_file.uses_local_sequence(target));
    assert!(
        serde_json::to_value(legacy_file)
            .unwrap()
            .get("inherits_source_sequence")
            .is_none()
    );

    let actions = RegionMetaActionList::decode(include_bytes!(
        "../../../../../tests/compatibility/manifest/region_edit/private-split.json"
    ))
    .unwrap();
    let reopened = RegionMetaActionList::decode(&actions.encode().unwrap()).unwrap();
    let RegionMetaAction::Edit(edit) = &reopened.actions[0] else {
        panic!("expected edit");
    };
    let local = &edit.files_to_add[0];
    let imported = &edit.files_to_add[1];
    assert!(local.uses_local_sequence(target));
    assert!(!local.is_effective_target_sequence_trusted(target));
    assert!(!imported.uses_local_sequence(target));
    assert!(imported.is_effective_target_sequence_trusted(target));
}

#[test]
fn test_decoded_row_group_size_is_optional_in_manifests() {
    let actions = RegionMetaActionList::decode(EDIT.as_bytes()).unwrap();
    let RegionMetaAction::Edit(edit) = &actions.actions[0] else {
        panic!("expected edit")
    };
    // Files written before the field read as unknown, and stay byte-identical when re-encoded.
    let legacy = edit.files_to_add[0].as_ref();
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
    let legacy = edit.files_to_add[0].as_ref();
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
    // A manifest that predates the statement still decodes, and re-encoding
    // does not invent the field.
    let legacy = edit.files_to_add[0].as_ref();
    assert!(legacy.row_sequence_provenance.is_none());
    assert!(!legacy.has_original_row_sequences());
    assert!(
        serde_json::to_value(legacy)
            .unwrap()
            .get("row_sequence_provenance")
            .is_none()
    );
}

#[test]
fn test_file_meta_copied_row_sequence_is_optional() {
    let actions = RegionMetaActionList::decode(EDIT.as_bytes()).unwrap();
    let RegionMetaAction::Edit(edit) = &actions.actions[0] else {
        panic!("expected edit");
    };
    let legacy = edit.files_to_add[0].as_ref();
    assert_eq!(None, legacy.copied_row_sequence);
    let mut encoded = serde_json::to_value(legacy).unwrap();
    assert!(encoded.get("copied_row_sequence").is_none());

    encoded["copied_row_sequence"] = json!(5);
    let copied: FileMeta = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(std::num::NonZeroU64::new(5), copied.copied_row_sequence);
    assert_eq!(encoded, serde_json::to_value(&copied).unwrap());
}
