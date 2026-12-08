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

use super::{Label, SeriesLabelBatch, SeriesLabels};

fn label(name: &str, value: &str) -> Label {
    Label {
        name: Arc::from(name),
        value: Arc::from(value),
    }
}

#[test]
fn metric_name_sorts_labels_and_rejects_ambiguous_identity() {
    let metric = SeriesLabels::try_new(
        Some(Arc::from("cpu")),
        vec![label("zone", "west"), label("host", "node-1")],
    )
    .unwrap();
    assert_eq!(metric.name(), Some("cpu"));
    assert_eq!(metric.tags()[0].name.as_ref(), "host");
    assert_eq!(metric.tags()[1].name.as_ref(), "zone");

    assert!(SeriesLabels::try_new(None, vec![label("x", "1"), label("x", "2")]).is_err());
    assert!(SeriesLabels::try_new(None, vec![label("__name__", "cpu")]).is_err());
}

#[test]
fn metric_identity_uses_contents_and_distinguishes_absent_from_empty() {
    let one = SeriesLabels::try_new(
        Some(Arc::from(String::from("cpu"))),
        vec![label("empty", ""), label("host", "a")],
    )
    .unwrap();
    let same = SeriesLabels::try_new(
        Some(Arc::from(String::from("cpu"))),
        vec![label("host", "a"), label("empty", "")],
    )
    .unwrap();
    assert_eq!(one, same);
    assert_eq!(one.get("empty"), Some(""));
    assert_eq!(one.get("missing"), None);
    assert_eq!(one.get("__name__"), Some("cpu"));
}

#[test]
fn metric_name_edits_retain_shared_labels_and_labels_are_copy_on_write() {
    let mut metric = SeriesLabels::try_new(
        Some(Arc::from("cpu")),
        vec![label("host", "a"), label("zone", "west")],
    )
    .unwrap();
    let sibling = metric.clone();
    assert!(std::ptr::eq(metric.tags(), sibling.tags()));

    metric.set("__name__", Arc::from("memory")).unwrap();
    assert!(std::ptr::eq(metric.tags(), sibling.tags()));
    assert_eq!(sibling.name(), Some("cpu"));

    metric.set("host", Arc::from("b")).unwrap();
    metric.set("rack", Arc::from("r1")).unwrap();
    assert_eq!(sibling.get("host"), Some("a"));
    assert_eq!(sibling.get("rack"), None);
    assert_eq!(
        metric
            .tags()
            .iter()
            .map(|tag| tag.name.as_ref())
            .collect::<Vec<_>>(),
        ["host", "rack", "zone"]
    );
    metric.remove("zone");
    assert_eq!(metric.get("zone"), None);
    assert_eq!(sibling.get("zone"), Some("west"));
}

#[test]
fn keep_only_and_remove_all_handle_metric_name_and_ordinary_labels() {
    let mut metric = SeriesLabels::try_new(
        Some(Arc::from("cpu")),
        vec![label("host", "a"), label("zone", "west")],
    )
    .unwrap();
    metric.keep_only(&["host"]);
    assert_eq!(metric.name(), None);
    assert_eq!(metric.tags().len(), 1);
    assert_eq!(metric.get("host"), Some("a"));

    metric.set("__name__", Arc::from("cpu")).unwrap();
    metric.set("zone", Arc::from("west")).unwrap();
    metric.remove_all(&["host", "__name__"]);
    assert_eq!(metric.name(), None);
    assert_eq!(metric.get("host"), None);
    assert_eq!(metric.get("zone"), Some("west"));
    metric.remove_all(&["zone"]);
    assert!(metric.tags().is_empty());
}

#[test]
fn batch_labels_borrow_values_and_retain_owner() {
    use super::{LabelStorage, SeriesLabelBatch};
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    let owner = Arc::new(());
    let weak = Arc::downgrade(&owner);
    let other: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let weak_column = Arc::downgrade(&other);
    let batch = RecordBatch::try_from_iter(vec![
        (
            "host",
            Arc::new(StringArray::from(vec![Some(""), None, Some("node")])) as ArrayRef,
        ),
        ("other", other),
    ])
    .unwrap();
    let batch =
        Arc::new(SeriesLabelBatch::try_new(batch, vec![(Arc::from("host"), 0)], owner).unwrap());
    assert!(weak_column.upgrade().is_none());
    let empty = SeriesLabels::from_batch(Some(Arc::from("cpu")), batch.clone(), 0).unwrap();
    let absent = SeriesLabels::from_batch(None, batch.clone(), 1).unwrap();
    assert!(SeriesLabels::from_batch(None, batch.clone(), 3).is_err());
    assert_eq!(empty.get("host"), Some(""));
    assert_eq!(absent.get("host"), None);
    assert_eq!(empty.logical_byte_size(), "cpu".len() + "host".len());
    assert_eq!(absent.logical_byte_size(), 0);
    assert_eq!(empty.tag_count(), 1);
    assert_eq!(absent.tag_count(), 0);
    assert_eq!(
        empty.logical_owned_bytes(),
        "cpu".len() + "host".len() + std::mem::size_of::<Label>()
    );
    assert_eq!(absent.logical_owned_bytes(), 0);
    let mut named = SeriesLabels::from_batch(Some(Arc::from("cpu")), batch.clone(), 2).unwrap();
    named.remove("__name__");
    assert_eq!(named.logical_byte_size(), "host".len() + "node".len());
    drop(named);
    let LabelStorage::Batch(view) = &empty.tags else {
        panic!("expected row view")
    };
    assert!(view.materialized.get().is_none());
    assert!(empty.select_tags(|_, value| !value.is_empty()).is_empty());
    assert!(absent.select_tags(|_, _| true).is_empty());
    assert_eq!(
        empty.select_tags(|name, _| name == "host"),
        [label("host", "")]
    );
    assert!(view.materialized.get().is_none());
    let mut clone = empty.clone();
    clone.set("host", Arc::from("other")).unwrap();
    assert_eq!(empty.get("host"), Some(""));
    assert_eq!(clone.get("host"), Some("other"));
    assert_eq!(
        empty,
        SeriesLabels::try_new(Some(Arc::from("cpu")), vec![label("host", "")]).unwrap()
    );
    // Representation changes must preserve keyed collections and persisted labels.
    let owned = SeriesLabels::try_new(Some(Arc::from("cpu")), vec![label("host", "")]).unwrap();
    let hash = |labels: &SeriesLabels| {
        use std::hash::{Hash, Hasher};
        let mut state = std::collections::hash_map::DefaultHasher::new();
        labels.hash(&mut state);
        state.finish()
    };
    assert_eq!(hash(&owned), hash(&empty));
    let encoded = serde_json::to_string(&empty).unwrap();
    assert_eq!(encoded, serde_json::to_string(&owned).unwrap());
    assert_eq!(
        empty,
        serde_json::from_str::<SeriesLabels>(&encoded).unwrap()
    );
    drop(batch);
    drop(absent);
    assert!(weak.upgrade().is_some());
    drop(empty);
    assert!(weak.upgrade().is_none());
}

#[test]
fn zero_label_batch_keeps_its_row_count_without_allocating_row_sizes() {
    let rows = 1_000_000_000;
    let batch = arrow::record_batch::RecordBatch::try_new_with_options(
        std::sync::Arc::new(arrow::datatypes::Schema::empty()),
        vec![],
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .unwrap();
    let labels = Arc::new(SeriesLabelBatch::try_new(batch, vec![], Arc::new(())).unwrap());
    assert!(labels.row_sizes.is_empty());
    assert!(labels.estimated_size() < 1024);
    let last = SeriesLabels::from_batch(Some("metric".into()), labels.clone(), rows - 1).unwrap();
    assert_eq!(last.name(), Some("metric"));
    assert_eq!(last.tag_count(), 0);
    assert!(SeriesLabels::from_batch(None, labels, rows).is_err());
}
