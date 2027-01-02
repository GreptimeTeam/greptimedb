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

use super::{Label, LabelStorage, SeriesLabels};

fn label(name: &str, value: &str) -> Label {
    Label {
        name: Arc::from(name),
        value: Arc::from(value),
    }
}

/// The unconditionally rebuilding `keep_only` the early return replaces, as an oracle.
fn keep_only_oracle(metric: &mut SeriesLabels, labels: &[&str]) {
    if !labels.contains(&"__name__") {
        metric.name = None;
    }
    let kept: Vec<_> = metric
        .tags()
        .iter()
        .filter(|tag| labels.contains(&tag.name.as_ref()))
        .cloned()
        .collect();
    if kept.len() != metric.tags().len() {
        metric.tags = LabelStorage::Owned(kept.into());
    }
}

/// The unconditionally rebuilding `remove_all` the early return replaces, as an oracle.
fn remove_all_oracle(metric: &mut SeriesLabels, labels: &[&str]) {
    if labels.contains(&"__name__") {
        metric.name = None;
    }
    let kept: Vec<_> = metric
        .tags()
        .iter()
        .filter(|tag| !labels.contains(&tag.name.as_ref()))
        .cloned()
        .collect();
    if kept.len() != metric.tags().len() {
        metric.tags = LabelStorage::Owned(kept.into());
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

/// Ordinary labels as `(name, value)` pairs.
type Tags<'a> = &'a [(&'a str, &'a str)];

/// The labels an operation names.
type Names<'a> = &'a [&'a str];

/// `(metric name, ordinary labels, labels the operation names)`.
type LabelCase = (Option<&'static str>, Tags<'static>, Names<'static>);

const LABEL_CASES: &[LabelCase] = &[
    // Nothing to drop: the existing label array already is the answer.
    (
        Some("cpu"),
        &[("host", "a"), ("zone", "west")],
        &["__name__", "host", "zone"],
    ),
    // No ordinary labels at all.
    (Some("cpu"), &[], &["__name__", "host"]),
    (None, &[], &[]),
    // Only the metric name changes; the label array stays shared.
    (
        Some("cpu"),
        &[("host", "a"), ("zone", "west")],
        &["host", "zone"],
    ),
    // Partial removal, with the metric name kept or dropped.
    (
        Some("cpu"),
        &[("host", "a"), ("zone", "west")],
        &["__name__", "host"],
    ),
    (Some("cpu"), &[("host", "a"), ("zone", "west")], &["host"]),
    // Every label removed or kept, and a selection the labels do not intersect.
    (Some("cpu"), &[("host", "a"), ("zone", "west")], &[]),
    (None, &[("host", "a")], &["host", "other"]),
];

/// Differentially checks one operation against its unconditionally rebuilding oracle.
fn assert_operation(
    apply: fn(&mut SeriesLabels, &[&str]),
    oracle: fn(&mut SeriesLabels, &[&str]),
    drops_tag: fn(Tags<'_>, Names<'_>) -> bool,
) {
    for &(name, tags, selection) in LABEL_CASES {
        let case = format!("name={name:?} tags={tags:?} selection={selection:?}");
        let input = SeriesLabels::try_new(
            name.map(Arc::from),
            tags.iter()
                .map(|&(name, value)| label(name, value))
                .collect(),
        )
        .unwrap();

        let mut actual = input.clone();
        apply(&mut actual, selection);
        let mut expected = input.clone();
        oracle(&mut expected, selection);

        assert_eq!(actual.name(), expected.name(), "{case}");
        assert_eq!(actual.tags().len(), expected.tags().len(), "{case}");
        for (got, want) in actual.tags().iter().zip(expected.tags()) {
            assert_eq!(
                (got.name.as_ref(), got.value.as_ref()),
                (want.name.as_ref(), want.value.as_ref()),
                "{case}"
            );
            // Kept labels keep sharing the strings they shared before.
            assert!(Arc::ptr_eq(&got.name, &want.name), "{case}");
            assert!(Arc::ptr_eq(&got.value, &want.value), "{case}");
        }

        if !drops_tag(tags, selection) {
            assert!(
                std::ptr::eq(actual.tags(), input.tags()),
                "unchanged labels must stay shared instead of being rebuilt: {case}"
            );
            // Nothing was dropped and the metric name did not change: the result is the input.
            if actual.name() == input.name() {
                assert_eq!(actual, input, "{case}");
            }
        }
    }
}

#[test]
fn keep_only_leaves_unchanged_labels_shared() {
    assert_operation(
        SeriesLabels::keep_only,
        keep_only_oracle,
        |tags, selection| tags.iter().any(|(name, _)| !selection.contains(name)),
    );
}

#[test]
fn remove_all_leaves_unchanged_labels_shared() {
    assert_operation(
        SeriesLabels::remove_all,
        remove_all_oracle,
        |tags, selection| tags.iter().any(|(name, _)| selection.contains(name)),
    );
}

/// A batch whose names are exactly those of `columns`.
fn label_batch(
    rows: usize,
    columns: Vec<(&str, arrow::array::ArrayRef)>,
    owner: Arc<dyn std::any::Any + Send + Sync>,
) -> crate::error::Result<Arc<super::SeriesLabelBatch>> {
    let (names, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    let names = super::LabelNames::try_new(names.into_iter().map(Arc::from).collect())?;
    let arrays = arrays.into_iter().enumerate().collect();
    super::SeriesLabelBatch::try_new(names, rows, arrays, owner).map(Arc::new)
}

#[test]
fn batch_labels_borrow_values_and_retain_owner() {
    use super::LabelStorage;
    use arrow::array::{ArrayRef, StringArray};
    let owner = Arc::new(());
    let weak = Arc::downgrade(&owner);
    let hosts = Arc::new(StringArray::from(vec![Some(""), None, Some("node")])) as ArrayRef;
    let batch = label_batch(3, vec![("host", hosts)], owner).unwrap();
    let empty = SeriesLabels::from_batch(Some(Arc::from("cpu")), batch.clone(), 0).unwrap();
    let absent = SeriesLabels::from_batch(None, batch.clone(), 1).unwrap();
    assert!(SeriesLabels::from_batch(None, batch.clone(), 3).is_err());
    assert_eq!(empty.get("host"), Some(""));
    assert_eq!(absent.get("host"), None);
    let LabelStorage::Batch { row: view, .. } = &empty.tags else {
        panic!("expected row view")
    };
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
fn local_labels_share_names_only_within_a_reader() {
    use arrow::array::{ArrayRef, StringArray};

    use super::{LabelNames, LocalLabels, SeriesLabelBatch};

    let name: Arc<str> = Arc::from("cpu");
    let host: Arc<str> = Arc::from("host");
    let names = LabelNames::try_new(vec![host.clone()]).unwrap();
    let series: Vec<_> = [vec![Some("a"), None], vec![Some(""), Some("b")]]
        .into_iter()
        .flat_map(|hosts| {
            let hosts = Arc::new(StringArray::from(hosts)) as ArrayRef;
            let batch = SeriesLabelBatch::try_new(names.clone(), 2, vec![(0, hosts)], Arc::new(()));
            let batch = Arc::new(batch.unwrap());
            [0, 1].map(|row| {
                SeriesLabels::from_batch(Some(name.clone()), batch.clone(), row).unwrap()
            })
        })
        .collect();

    // One reader returns rows of both batches, interleaved.
    let mut reader = LocalLabels::default();
    let local = [0, 2, 1, 3].map(|i| {
        let local = reader.localize(&series[i]);
        assert_eq!(local.get("host"), series[i].get("host"));
        assert_eq!(local.tags(), series[i].tags());
        local
    });
    let local_name = local[0].name.as_ref().unwrap();
    let local_host = &local[0].tags()[0].name;
    assert!(!Arc::ptr_eq(local_name, &name));
    assert!(!Arc::ptr_eq(local_host, &host));
    for labels in &local {
        assert!(Arc::ptr_eq(labels.name.as_ref().unwrap(), local_name));
        for tag in labels.tags() {
            assert!(Arc::ptr_eq(&tag.name, local_host));
        }
    }

    // A reader of the same series has its own names but does not materialize the row again.
    let other = LocalLabels::default().localize(&series[0]);
    assert!(!Arc::ptr_eq(other.name.as_ref().unwrap(), local_name));
    assert!(std::ptr::eq(other.tags(), local[0].tags()));

    // Other names replace the copies.
    let jobs = Arc::new(StringArray::from(vec!["a"])) as ArrayRef;
    let batch = label_batch(1, vec![("job", jobs)], Arc::new(())).unwrap();
    let renamed = SeriesLabels::from_batch(Some(Arc::from("memory")), batch, 0).unwrap();
    let renamed = reader.localize(&renamed);
    assert_eq!(renamed.name(), Some("memory"));
    assert_eq!(renamed.get("host"), None);
    assert_eq!(renamed.tags(), [label("job", "a")]);
}

#[test]
fn batch_labels_mix_plain_and_dictionary_strings() {
    use arrow::array::{ArrayRef, DictionaryArray, StringArray, UInt32Array};
    use arrow::datatypes::UInt32Type;

    let hosts = DictionaryArray::<UInt32Type>::try_new(
        UInt32Array::from(vec![Some(2), None, Some(0), Some(1), Some(2)]),
        Arc::new(StringArray::from(vec![None, Some(""), Some("node")])),
    )
    .unwrap();
    let make_batch = |host: ArrayRef| {
        let zone = Arc::new(StringArray::from(vec!["west"; 5])) as ArrayRef;
        label_batch(5, vec![("host", host), ("zone", zone)], Arc::new(())).unwrap()
    };
    let mixed = make_batch(Arc::new(hosts));
    let plain = make_batch(Arc::new(StringArray::from(vec![
        Some("node"),
        None,
        None,
        Some(""),
        Some("node"),
    ])));
    for row in 0..5 {
        let actual = SeriesLabels::from_batch(None, mixed.clone(), row).unwrap();
        let expected = SeriesLabels::from_batch(None, plain.clone(), row).unwrap();
        assert_eq!(actual.get("host"), expected.get("host"));
        assert_eq!(actual.tags(), expected.tags());
        assert_eq!(actual.detached(), expected.detached());
    }
}

#[test]
fn batch_labels_reject_non_string_dictionary_values() {
    use arrow::array::{DictionaryArray, UInt32Array};
    use arrow::datatypes::UInt32Type;

    let hosts = DictionaryArray::<UInt32Type>::try_new(
        UInt32Array::from(vec![0]),
        Arc::new(UInt32Array::from(vec![42])),
    )
    .unwrap();
    assert!(label_batch(1, vec![("host", Arc::new(hosts))], Arc::new(())).is_err());
}

#[test]
fn sparse_batch_labels_keep_only_existing_labels() {
    use arrow::array::{Array, ArrayRef, DictionaryArray, StringArray, UInt32Array};
    use arrow::datatypes::UInt32Type;

    use super::{BatchLayout, LabelNames, SeriesLabelBatch};

    const ROWS: usize = 512;
    const TAGS: usize = 300;
    let names = (0..TAGS).map(|tag| Arc::from(format!("tag_{tag:03}")));
    let names = LabelNames::try_new(names.collect()).unwrap();
    // Row `r` has tags `r % 100` and `r % 100 + 100`. No row has the last 100 tags.
    let value = |tag: usize, row: usize| {
        (tag < 200 && row % 100 == tag % 100).then(|| match row % 3 {
            0 => String::new(),
            _ => format!("v{}", row % 200),
        })
    };
    let dictionary = |tag: usize| {
        let strings = StringArray::from_iter((0..ROWS).map(|row| value(tag, row)));
        let keys = UInt32Array::from_iter(
            (0..ROWS as u32).map(|row| strings.is_valid(row as usize).then_some(row)),
        );
        Arc::new(DictionaryArray::<UInt32Type>::try_new(keys, Arc::new(strings)).unwrap())
    };
    let columns = (0..TAGS)
        .map(|tag| match tag % 2 {
            0 => (tag, dictionary(tag) as ArrayRef),
            _ => {
                let strings = StringArray::from_iter((0..ROWS).map(|row| value(tag, row)));
                (tag, Arc::new(strings) as ArrayRef)
            }
        })
        .collect();
    let batch = Arc::new(SeriesLabelBatch::try_new(names, ROWS, columns, Arc::new(())).unwrap());
    let BatchLayout::SparseRows { cells, .. } = &batch.layout else {
        panic!("sparse labels must not keep columns")
    };
    assert_eq!(cells.len(), 2 * ROWS);
    for row in 0..ROWS {
        let labels = SeriesLabels::from_batch(None, batch.clone(), row).unwrap();
        for tag in 0..TAGS {
            let expected = value(tag, row);
            assert_eq!(labels.get(&format!("tag_{tag:03}")), expected.as_deref());
        }
        let expected = (0..TAGS)
            .filter_map(|tag| Some(label(&format!("tag_{tag:03}"), &value(tag, row)?)))
            .collect::<Vec<_>>();
        assert_eq!(
            labels.logical_byte_size(),
            expected
                .iter()
                .map(|label| label.name.len() + label.value.len())
                .sum::<usize>()
        );
        assert_eq!(labels.tags(), expected);
    }
}

#[test]
fn detached_batch_labels_release_the_batch() {
    use super::LabelStorage;
    use arrow::array::{ArrayRef, StringArray};
    let owner = Arc::new(());
    let weak = Arc::downgrade(&owner);
    let hosts = Arc::new(StringArray::from(vec![Some("node")])) as ArrayRef;
    let batch = label_batch(1, vec![("host", hosts)], owner).unwrap();
    let view = SeriesLabels::from_batch(Some(Arc::from("cpu")), batch.clone(), 0).unwrap();
    assert!(matches!(view.tags, LabelStorage::Batch { .. }));

    let detached = view.detached();
    let LabelStorage::Owned(tags) = &detached.tags else {
        panic!("expected owned labels")
    };
    assert_eq!(view.tags(), &tags[..]);

    // The view keeps the batch alive; the detached value holds the materialized array instead,
    // so dropping both the view and the batch handle releases the owner.
    drop(view);
    assert!(weak.upgrade().is_some(), "the batch handle still owns it");
    drop(batch);
    assert!(
        weak.upgrade().is_none(),
        "a detached value must not keep the scan batch alive"
    );

    // Owned labels keep sharing their array rather than copying it.
    let owned = SeriesLabels::try_new(Some(Arc::from("cpu")), vec![label("host", "node")]).unwrap();
    let again = owned.detached();
    let (LabelStorage::Owned(a), LabelStorage::Owned(b)) = (&owned.tags, &again.tags) else {
        panic!("expected owned labels")
    };
    assert!(Arc::ptr_eq(a, b));
}

/// The chunks of a series come as rows of different batches, and each is compared with the last.
#[test]
fn batch_labels_compare_without_expanding() {
    use std::hash::{DefaultHasher, Hash, Hasher};

    use arrow::array::StringArray;

    let view = |host: &str| {
        let columns: Vec<(&str, arrow::array::ArrayRef)> = vec![
            ("host", Arc::new(StringArray::from(vec![host]))),
            ("pod", Arc::new(StringArray::from(vec![None::<&str>]))),
        ];
        let batch = label_batch(1, columns, Arc::new(())).unwrap();
        SeriesLabels::from_batch(Some(Arc::from("cpu")), batch, 0).unwrap()
    };
    let hash = |labels: &SeriesLabels| {
        let mut hasher = DefaultHasher::new();
        labels.hash(&mut hasher);
        hasher.finish()
    };
    let owned = SeriesLabels::try_new(Some(Arc::from("cpu")), vec![label("host", "a")]).unwrap();
    let (a, again, b) = (view("a"), view("a"), view("b"));
    assert_eq!(a, again);
    assert_eq!(a, owned);
    assert_ne!(a, b);
    assert_eq!(hash(&a), hash(&owned));
    assert_eq!(format!("{a:?}"), format!("{owned:?}"));
    for labels in [&a, &again, &b] {
        assert!(labels.owned_tags().is_none());
    }
}

/// A narrowed series compares equal to a complete one, whichever labels it dropped.
#[test]
fn a_digest_ignores_empty_values_and_follows_dropped_labels() {
    use super::{OMITTED_LABELS_DIGEST, label_digest, omitted_labels_value};

    let all = |_: &str| true;
    let series = |tags: &[(&str, &str)]| {
        let tags = tags.iter().map(|(name, value)| label(name, value));
        SeriesLabels::try_new(Some(Arc::from("m")), tags.collect()).unwrap()
    };
    let complete = series(&[("a", "1"), ("b", "2"), ("c", "3")]);
    let dropped = label_digest("a", "1").wrapping_add(label_digest("c", "3"));
    let narrowed = |id| {
        series(&[
            ("b", "2"),
            (OMITTED_LABELS_DIGEST, &omitted_labels_value(dropped, id)),
        ])
    };
    assert_eq!(complete.digest(all), narrowed(Some(7)).digest(all));
    assert_ne!(narrowed(Some(7)), narrowed(None));
    let narrowed = narrowed(None);
    assert_eq!(complete.digest(all), narrowed.digest(all));
    assert_eq!(
        complete.digest(|name| name != "b"),
        narrowed.digest(|name| name != "b")
    );
    assert_eq!(
        complete.digest(all),
        series(&[("a", "1"), ("b", "2"), ("c", "3"), ("d", "")]).digest(all)
    );
    // A query can write this label too. A value the scan does not write is digested as text.
    let digest = omitted_labels_value(dropped, None);
    let written = ["-a", "-b"].map(|suffix| {
        let value = format!("{digest}{suffix}");
        series(&[(OMITTED_LABELS_DIGEST, &value)]).digest(all)
    });
    assert_ne!(written[0], written[1]);
    for other in [
        series(&[("a", "2"), ("b", "1"), ("c", "3")]),
        series(&[("a", "1"), ("b", "2")]),
        series(&[("a", "12"), ("b", ""), ("c", "3")]),
    ] {
        assert_ne!(complete.digest(all), other.digest(all), "{other:?}");
    }
}
