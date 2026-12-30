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

use std::ops::Range;

use super::build::BuildStats;
use super::encode::{OutBlob, OutNode, serialize};
use super::format;
use super::read::inspect;
use super::*;

const COLUMN: u32 = 7;
const BUDGET: usize = 1 << 20;

/// One step of a path in the reference model.
#[derive(Clone, PartialEq, Eq, Debug)]
enum Step {
    Field(String),
    Array,
}

type Path = Vec<Step>;

fn edges(path: &Path) -> Vec<Edge<'_>> {
    path.iter()
        .map(|step| match step {
            Step::Field(name) => Edge::Field(name.as_str()),
            Step::Array => Edge::ArrayElement,
        })
        .collect()
}

fn field(name: &str) -> Path {
    vec![Step::Field(name.to_owned())]
}

fn one_range(r: Range<u64>) -> Option<Vec<Range<u64>>> {
    Some(std::iter::once(r).collect())
}

fn push_rows(builder: &mut Builder, rows: &[Vec<Path>]) {
    for paths in rows {
        for path in paths {
            let mut node = 0;
            for edge in edges(path) {
                node = builder.child(node, edge).expect("child");
            }
        }
        assert!(builder.finish_row());
    }
}

/// Reference model of the presence answers: which paths each row holds.
struct Corpus {
    granularity: u32,
    rows: Vec<Vec<Path>>,
}

impl Corpus {
    fn new(granularity: u32, rows: Vec<Vec<Path>>) -> Self {
        Corpus { granularity, rows }
    }

    fn total_rows(&self) -> u64 {
        self.rows.len() as u64
    }

    fn paths(&self) -> Vec<Path> {
        let mut paths: Vec<Path> = Vec::new();
        for row in &self.rows {
            for path in row {
                if !paths.contains(path) {
                    paths.push(path.clone());
                }
            }
        }
        paths
    }

    /// Expected answer of a presence query: the segments holding the path, as
    /// row ranges with adjacent segments merged.
    fn expected(&self, path: &Path) -> Vec<Range<u64>> {
        let stride = self.granularity as u64;
        let mut ranges: Vec<Range<u64>> = Vec::new();
        let mut previous: Option<u64> = None;
        for (row, paths) in self.rows.iter().enumerate() {
            if !paths.contains(path) {
                continue;
            }
            let segment = row as u64 / stride;
            if previous == Some(segment) {
                continue;
            }
            previous = Some(segment);
            let start = segment * stride;
            let end = (start + stride).min(self.total_rows());
            match ranges.last_mut() {
                Some(last) if last.end == start => last.end = end,
                _ => ranges.push(start..end),
            }
        }
        ranges
    }

    fn blob(&self) -> Vec<u8> {
        let (blob, stats) = self.try_blob(BUDGET);
        assert_eq!(stats.abandoned, None);
        blob.expect("blob")
    }

    fn try_blob(&self, budget: usize) -> (Option<Vec<u8>>, BuildStats) {
        let mut builder = Builder::new(COLUMN, self.granularity, budget).expect("builder");
        for (row, paths) in self.rows.iter().enumerate() {
            for path in paths {
                let mut node = 0;
                for edge in edges(path) {
                    match builder.child(node, edge) {
                        Some(child) => node = child,
                        None => {
                            let outcome = builder.into_outcome();
                            return (outcome.blob, outcome.stats);
                        }
                    }
                }
            }
            if !builder.finish_row() {
                let outcome = builder.into_outcome();
                assert_eq!(outcome.stats.rows, row as u64 + 1);
                return (outcome.blob, outcome.stats);
            }
        }
        let outcome = builder.into_outcome();
        (outcome.blob, outcome.stats)
    }

    fn check(&self, blob: &[u8]) {
        let directory = Directory::parse(blob, COLUMN, self.total_rows()).expect("parse directory");
        assert_eq!(directory.total_rows(), self.total_rows());
        assert_eq!(directory.granularity(), self.granularity);
        assert_eq!(
            directory.segment_count(),
            self.total_rows().div_ceil(self.granularity as u64) as u32
        );
        assert!(directory.has_postings());
        for path in self.paths() {
            assert_eq!(
                directory.lookup(&edges(&path)),
                Some(self.expected(&path)),
                "path {path:?}"
            );
        }
        let present = self.paths();
        for absent in [
            field("missing"),
            vec![
                Step::Field("a".to_owned()),
                Step::Field("missing".to_owned()),
            ],
            vec![Step::Field("a".to_owned()), Step::Array, Step::Array],
            vec![Step::Array, Step::Field("a".to_owned())],
            vec![
                Step::Field("b".to_owned()),
                Step::Array,
                Step::Field("c".to_owned()),
            ],
        ] {
            if present.contains(&absent) {
                continue;
            }
            assert_eq!(
                directory.lookup(&edges(&absent)),
                Some(Vec::new()),
                "absent path {absent:?}"
            );
        }
        assert_eq!(directory.lookup(&[]), None);
    }
}

/// Deterministic random source, so a failure reproduces from its seed.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        let mut value = self.0;
        value ^= value >> 12;
        value ^= value << 25;
        value ^= value >> 27;
        self.0 = value;
        value.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

const VOCABULARY: [&str; 4] = ["a", "b", "c", ""];

fn grow(rng: &mut Rng, prefix: &mut Path, depth: usize, paths: &mut Vec<Path>) {
    if depth >= 3 {
        return;
    }
    for name in VOCABULARY {
        if rng.below(4) != 0 {
            continue;
        }
        prefix.push(Step::Field(name.to_owned()));
        paths.push(prefix.clone());
        grow(rng, prefix, depth + 1, paths);
        prefix.pop();
    }
    if rng.below(4) == 0 {
        prefix.push(Step::Array);
        paths.push(prefix.clone());
        grow(rng, prefix, depth + 1, paths);
        prefix.pop();
    }
}

fn random_corpus(seed: u64, rows: usize, granularity: u32) -> Corpus {
    let mut rng = Rng::new(seed);
    let mut corpus = Vec::with_capacity(rows);
    for _ in 0..rows {
        let mut paths: Vec<Path> = Vec::new();
        if rng.below(8) != 0 {
            grow(&mut rng, &mut Vec::new(), 0, &mut paths);
        }
        let mut unique: Vec<Path> = Vec::new();
        for path in paths {
            if !unique.contains(&path) {
                unique.push(path);
            }
        }
        corpus.push(unique);
    }
    Corpus::new(granularity, corpus)
}

/// Node table geometry of a valid blob.
fn geometry(blob: &[u8]) -> (usize, usize, u32) {
    let header = format::parse_header(blob).expect("header");
    let record_len = format::node_record_len(&header.widths);
    let node_start = header.postings_offset as usize - header.node_table_len as usize;
    (node_start, record_len, header.node_count)
}

fn node_record(blob: &[u8], node: u32) -> format::NodeRecord {
    let header = format::parse_header(blob).expect("header");
    let record_len = format::node_record_len(&header.widths);
    let start = header.postings_offset as usize - header.node_table_len as usize;
    let table = &blob[start..start + header.node_table_len as usize];
    format::read_node(table, &header.widths, record_len, node).expect("record")
}

fn write_node_record(blob: &mut [u8], node: u32, target: &format::NodeRecord) {
    let header = format::parse_header(blob).expect("header");
    let record_len = format::node_record_len(&header.widths);
    let start = header.postings_offset as usize - header.node_table_len as usize;
    let mut bytes = Vec::new();
    format::write_node(&mut bytes, &header.widths, target).expect("node");
    assert_eq!(bytes.len(), record_len);
    let at = start + node as usize * record_len;
    blob[at..at + record_len].copy_from_slice(&bytes);
}

/// Node id of the top level field `name`.
fn node_for(blob: &[u8], directory: &Directory<'_>, name: &str) -> u32 {
    for key in 0..directory.field_count() {
        if directory.field_key(key) != Some(name.as_bytes()) {
            continue;
        }
        for node in 1..directory.node_count() {
            let record = node_record(blob, node);
            if (record.kind, record.key) == (format::NODE_FIELD, key) {
                return node;
            }
        }
    }
    panic!("no node for field {name}");
}

#[test]
fn blob_name_carries_column_and_version() {
    assert_eq!(
        blob_name(COLUMN),
        format!("greptime-json-path-index-v{FORMAT_VERSION}-{COLUMN}")
    );
    assert_ne!(blob_name(1), blob_name(2));
}

#[test]
fn invalid_granularity_is_rejected() {
    assert!(Builder::new(COLUMN, 0, BUDGET).is_none());
    assert!(Builder::new(COLUMN, 1, BUDGET).is_some());
}

#[test]
fn one_row_presence_round_trips() {
    let corpus = Corpus::new(
        1024,
        vec![vec![
            field("a"),
            vec![Step::Field("a".to_owned()), Step::Field("b".to_owned())],
            vec![
                Step::Field("a".to_owned()),
                Step::Array,
                Step::Field("c".to_owned()),
            ],
        ]],
    );
    let blob = corpus.blob();
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, 1).expect("parse");
    assert_eq!(
        directory.lookup(&[Edge::Field("a"), Edge::ArrayElement, Edge::Field("c")]),
        one_range(0..1)
    );
    assert_eq!(directory.node_count(), 5);
}

#[test]
fn empty_rows_still_count() {
    let corpus = Corpus::new(
        2,
        vec![Vec::new(), vec![field("a")], Vec::new(), Vec::new()],
    );
    let blob = corpus.blob();
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, 4).expect("parse");
    assert_eq!(directory.total_rows(), 4);
    assert_eq!(directory.lookup(&[Edge::Field("a")]), one_range(0..2));
    assert_eq!(directory.lookup(&[Edge::Field("b")]), Some(Vec::new()));
}

#[test]
fn complete_presence_is_all() {
    let corpus = Corpus::new(4, vec![vec![field("a")]; 10]);
    let blob = corpus.blob();
    corpus.check(&blob);
    let stats = inspect(&blob).expect("inspect");
    assert_eq!(stats.posting_kinds[format::POSTING_ALL as usize], 1);
    assert_eq!(stats.unique_postings, 1);
    let directory = Directory::parse(&blob, COLUMN, 10).expect("parse");
    assert_eq!(directory.lookup(&[Edge::Field("a")]), one_range(0..10));
}

#[test]
fn short_tail_clips_the_last_segment() {
    let mut rows = vec![Vec::new(); 10];
    rows[9] = vec![field("a")];
    let corpus = Corpus::new(4, rows);
    let blob = corpus.blob();
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, 10).expect("parse");
    assert_eq!(directory.segment_count(), 3);
    assert_eq!(directory.lookup(&[Edge::Field("a")]), one_range(8..10));
}

#[test]
fn adjacent_segments_merge_into_one_range() {
    let mut rows = vec![Vec::new(); 10];
    rows[0] = vec![field("a")];
    rows[3] = vec![field("a")];
    rows[4] = vec![field("a")];
    let corpus = Corpus::new(4, rows);
    let blob = corpus.blob();
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, 10).expect("parse");
    assert_eq!(directory.lookup(&[Edge::Field("a")]), one_range(0..8));
}

#[test]
fn posting_encoding_follows_the_encoded_cost() {
    let mut rows = vec![Vec::new(); 300];
    for (row, paths) in rows.iter_mut().enumerate() {
        paths.push(field("all"));
        if row < 100 {
            paths.push(field("dense"));
        }
        if row == 3 {
            paths.push(field("single"));
        }
        if row == 7 || row == 250 {
            paths.push(field("sparse"));
        }
    }
    let corpus = Corpus::new(1, rows);
    let blob = corpus.blob();
    corpus.check(&blob);
    let stats = inspect(&blob).expect("inspect");
    for (kind, count) in stats.posting_kinds.iter().enumerate() {
        assert!(*count >= 1, "posting kind {kind} not exercised: {stats:?}");
    }
    let directory = Directory::parse(&blob, COLUMN, 300).expect("parse");
    assert_eq!(directory.segment_count(), 300);
    // 38 bytes as a bitset, at most 22 as a roaring bitmap of two values.
    assert_eq!(node_record(&blob, 4).posting, format::POSTING_ROARING);
    assert_eq!(node_record(&blob, 2).posting, format::POSTING_BITSET);
    assert_eq!(node_record(&blob, 3).posting, format::POSTING_SINGLE);
    assert_eq!(node_record(&blob, 1).posting, format::POSTING_ALL);
}

#[test]
fn identical_posting_bodies_are_stored_once() {
    let mut rows = vec![Vec::new(); 16];
    for (row, paths) in rows.iter_mut().enumerate() {
        if row < 4 {
            paths.push(field("a"));
            paths.push(field("b"));
        }
        if (8..12).contains(&row) {
            paths.push(field("c"));
            paths.push(field("d"));
        }
    }
    let corpus = Corpus::new(2, rows);
    let blob = corpus.blob();
    corpus.check(&blob);
    let stats = inspect(&blob).expect("inspect");
    // a and b share one body, c and d share another.
    assert_eq!(stats.unique_postings, 2);
    assert_eq!(stats.shared_nodes, 2);
    assert!(stats.shared_posting_bytes > 0);
    assert_eq!(stats.unique_posting_bytes, stats.postings_bytes as u64);
}

#[test]
fn differential_against_the_reference_model() {
    for seed in 0..8 {
        for granularity in [1, 3, 4, 1024] {
            let corpus = random_corpus(seed, 27, granularity);
            let blob = corpus.blob();
            corpus.check(&blob);
            let stats = inspect(&blob).expect("inspect");
            assert_eq!(stats.total_rows, corpus.total_rows());
        }
    }
}

#[test]
fn deep_paths_keep_their_edge_kinds() {
    let corpus = Corpus::new(
        8,
        vec![
            vec![
                field("a"),
                vec![Step::Field("a".to_owned()), Step::Array],
                vec![
                    Step::Field("a".to_owned()),
                    Step::Array,
                    Step::Array,
                    Step::Field("b".to_owned()),
                ],
            ],
            vec![
                vec![Step::Field("a".to_owned()), Step::Array, Step::Array],
                vec![
                    Step::Field("a".to_owned()),
                    Step::Array,
                    Step::Array,
                    Step::Field("b".to_owned()),
                ],
            ],
        ],
    );
    let blob = corpus.blob();
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, 2).expect("parse");
    assert_eq!(
        directory.lookup(&[
            Edge::Field("a"),
            Edge::ArrayElement,
            Edge::ArrayElement,
            Edge::Field("b")
        ]),
        one_range(0..2)
    );
    assert_eq!(
        directory.lookup(&[Edge::Field("a"), Edge::ArrayElement, Edge::Field("b")]),
        Some(Vec::new())
    );
}

#[test]
fn the_same_field_under_different_parents_stays_distinct() {
    let corpus = Corpus::new(
        1,
        vec![
            vec![
                field("a"),
                field("b"),
                vec![Step::Field("a".to_owned()), Step::Field("b".to_owned())],
            ],
            vec![field("a")],
        ],
    );
    let blob = corpus.blob();
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, 2).expect("parse");
    assert_eq!(directory.lookup(&[Edge::Field("a")]), one_range(0..2));
    assert_eq!(
        directory.lookup(&[Edge::Field("a"), Edge::Field("b")]),
        one_range(0..1)
    );
    assert_eq!(directory.lookup(&[Edge::Field("b")]), one_range(0..1));
    assert_eq!(directory.field_count(), 2);
}

#[test]
fn empty_field_names_and_arrays_coexist() {
    let corpus = Corpus::new(
        4,
        vec![vec![
            vec![Step::Field(String::new())],
            vec![Step::Array],
            vec![Step::Field(String::new()), Step::Array],
        ]],
    );
    let blob = corpus.blob();
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, 1).expect("parse");
    assert_eq!(directory.lookup(&[Edge::Field("")]), one_range(0..1));
    assert_eq!(directory.lookup(&[Edge::ArrayElement]), one_range(0..1));
    assert_eq!(
        directory.lookup(&[Edge::Field(""), Edge::ArrayElement]),
        one_range(0..1)
    );
}

#[test]
fn an_empty_column_is_still_a_valid_blob() {
    let corpus = Corpus::new(4, Vec::new());
    let blob = corpus.blob();
    corpus.check(&blob);
    let stats = inspect(&blob).expect("inspect");
    assert_eq!(stats.total_rows, 0);
    assert_eq!(stats.segment_count, 0);
    assert_eq!(stats.node_count, 1);
}

#[test]
fn the_memory_budget_abandons_the_build() {
    let corpus = random_corpus(11, 200, 4);
    let (blob, stats) = corpus.try_blob(4096);
    assert_eq!(blob, None);
    assert_eq!(stats.abandoned, Some(AbandonReason::BudgetExceeded));
    assert!(stats.peak_memory > stats.budget);
    assert!(stats.rows > 0);
}

#[test]
fn the_serialization_scratch_space_is_charged() {
    let corpus = random_corpus(12, 40, 4);
    let (full, stats) = corpus.try_blob(BUDGET);
    assert!(full.is_some());
    assert!(stats.peak_memory <= stats.budget);
    let (blob, stats) = corpus.try_blob(stats.peak_memory);
    match blob {
        Some(blob) => assert!(!blob.is_empty()),
        None => assert_eq!(
            stats.abandoned,
            Some(AbandonReason::SerializeBudgetExceeded)
        ),
    }
}

#[test]
fn an_unknown_parent_abandons_the_build() {
    let mut builder = Builder::new(COLUMN, 4, BUDGET).expect("builder");
    assert!(builder.child(1, Edge::Field("a")).is_none());
    assert_eq!(builder.abandoned(), Some(AbandonReason::InvalidParent));
    assert!(!builder.finish_row());
    assert!(builder.child(0, Edge::Field("a")).is_none());
    assert!(builder.finish().is_none());
    let outcome = Builder::new(COLUMN, 4, BUDGET).unwrap().into_outcome();
    assert_eq!(outcome.stats.abandoned, None);
    assert!(outcome.blob.is_some());
}

#[test]
fn reusing_a_parent_from_another_segment_abandons_the_build() {
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    let parent = builder.child(0, Edge::Field("a")).expect("parent in row 0");
    assert!(builder.finish_row());
    // Reusing row 0's node in row 1 would record `b` in segment 1 while `a`
    // stays in segment 0.
    assert!(builder.child(parent, Edge::Field("b")).is_none());
    assert_eq!(builder.abandoned(), Some(AbandonReason::InvalidParent));
    assert!(!builder.finish_row());
    assert!(builder.finish().is_none());
}

#[test]
fn a_parent_reported_again_in_the_next_segment_is_accepted() {
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    let parent = builder.child(0, Edge::Field("a")).expect("parent in row 0");
    assert!(builder.finish_row());
    let next_parent = builder.child(0, Edge::Field("a")).expect("parent in row 1");
    assert_eq!(next_parent, parent);
    assert!(builder.child(next_parent, Edge::Field("b")).is_some());
    assert!(builder.finish_row());
    let outcome = builder.into_outcome();
    assert_eq!(outcome.stats.abandoned, None);
    assert!(outcome.blob.is_some());
}

#[test]
fn memory_usage_grows_with_the_trie() {
    let mut builder = Builder::new(COLUMN, 4, BUDGET).expect("builder");
    let empty = builder.memory_usage();
    for _ in 0..10 {
        builder.child(0, Edge::Field("a"));
        builder.finish_row();
    }
    let used = builder.memory_usage();
    assert!(used > empty);
    assert!(used < BUDGET);
}

#[test]
fn a_sparse_roaring_posting_fits_a_megabyte_budget() {
    const ROWS: u32 = 2_097_152;
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    for row in 0..ROWS {
        if row % 32 == 0 {
            assert!(builder.child(0, Edge::Field("a")).is_some(), "row {row}");
        }
        assert!(builder.finish_row(), "row {row}");
    }
    let outcome = builder.into_outcome();
    assert_eq!(outcome.stats.abandoned, None);
    assert!(outcome.stats.peak_memory <= outcome.stats.budget);
    let blob = outcome.blob.expect("blob");
    let stats = inspect(&blob).expect("inspect");
    assert_eq!(stats.posting_kinds[format::POSTING_ROARING as usize], 1);
    let directory = Directory::parse(&blob, COLUMN, u64::from(ROWS)).expect("parse");
    let ranges = directory.lookup(&[Edge::Field("a")]).expect("lookup");
    assert_eq!(ranges.len(), (ROWS / 32) as usize);
    let last = u64::from(ROWS - 32);
    assert_eq!(ranges.first(), Some(&(0..1u64)));
    assert_eq!(ranges.last(), Some(&(last..last + 1)));
}

#[test]
fn identity_mismatch_is_rejected() {
    let corpus = Corpus::new(4, vec![vec![field("a")]; 4]);
    let blob = corpus.blob();
    assert!(Directory::parse(&blob, COLUMN + 1, 4).is_none());
    assert!(Directory::parse(&blob, COLUMN, 5).is_none());
    assert!(Directory::parse(&blob, COLUMN, 4).is_some());
}

#[test]
fn unknown_versions_and_codes_are_rejected() {
    let corpus = Corpus::new(4, vec![vec![field("a")]; 4]);
    let blob = corpus.blob();

    let mut version = blob.clone();
    version[4] = FORMAT_VERSION + 1;
    assert!(format::reseal(&mut version).is_some());
    assert!(Directory::parse(&version, COLUMN, 4).is_none());
    assert!(inspect(&version).is_none());

    let mut width = blob.clone();
    width[7] = 3;
    assert!(format::reseal(&mut width).is_some());
    assert!(Directory::parse(&width, COLUMN, 4).is_none());

    let mut flags = blob.clone();
    flags[5] = 1;
    assert!(format::reseal(&mut flags).is_some());
    assert!(Directory::parse(&flags, COLUMN, 4).is_none());

    let mut padding = blob.clone();
    padding[90] = 1;
    assert!(format::reseal(&mut padding).is_some());
    assert!(Directory::parse(&padding, COLUMN, 4).is_none());

    let (node_start, record_len, _) = geometry(&blob);
    let mut posting = blob.clone();
    posting[node_start + record_len + 1] = 9;
    assert!(format::reseal(&mut posting).is_some());
    assert!(Directory::parse(&posting, COLUMN, 4).is_none());
}

#[test]
fn truncated_or_padded_blobs_are_rejected() {
    let corpus = random_corpus(21, 12, 4);
    let blob = corpus.blob();
    for len in 0..blob.len() {
        assert!(
            Directory::parse(&blob[..len], COLUMN, corpus.total_rows()).is_none(),
            "prefix of {len} bytes parsed"
        );
    }
    let mut padded = blob.clone();
    padded.push(0);
    assert!(Directory::parse(&padded, COLUMN, corpus.total_rows()).is_none());
    assert!(Directory::parse(&blob, COLUMN, corpus.total_rows()).is_some());
}

#[test]
fn out_of_bounds_topology_is_rejected() {
    let corpus = Corpus::new(4, vec![vec![field("a"), field("b")]; 4]);
    let blob = corpus.blob();
    let (node_start, record_len, node_count) = geometry(&blob);
    let header = format::parse_header(&blob).expect("header");
    let first_child_at = node_start + 2 + header.widths.key.len();
    let child_count_at = first_child_at + header.widths.node.len();

    let mut child = blob.clone();
    child[first_child_at] = 9;
    assert!(format::reseal(&mut child).is_some());
    assert!(Directory::parse(&child, COLUMN, 4).is_none());

    let mut count = blob.clone();
    count[child_count_at] = node_count as u8 + 1;
    assert!(format::reseal(&mut count).is_some());
    assert!(Directory::parse(&count, COLUMN, 4).is_none());
    assert!(format::reseal(&mut blob.clone()).is_some());

    let _ = record_len;
}

fn posting_corpus() -> Corpus {
    let mut rows = vec![Vec::new(); 38];
    for (row, paths) in rows.iter_mut().enumerate() {
        if row == 3 || row == 30 {
            paths.push(field("sparse"));
        }
        if row < 6 {
            paths.push(field("dense"));
        }
        if row == 3 {
            paths.push(field("one"));
        }
    }
    Corpus::new(1, rows)
}

#[test]
fn illegal_postings_report_unknown() {
    let corpus = posting_corpus();
    let blob = corpus.blob();
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, 38).expect("parse");
    let header = format::parse_header(&blob).expect("header");
    let postings_at = header.postings_offset as usize;

    let single = node_record(&blob, node_for(&blob, &directory, "one"));
    assert_eq!(single.posting, format::POSTING_SINGLE);
    assert_eq!(single.post_len, 0);
    assert_eq!(single.post_offset, 3);

    let bitset = node_record(&blob, node_for(&blob, &directory, "dense"));
    assert_eq!(bitset.posting, format::POSTING_BITSET);
    let mut broken = blob.clone();
    let body = postings_at + bitset.post_offset as usize + format::POSTING_CRC_LEN as usize;
    let last = body + bitset.post_len as usize - format::POSTING_CRC_LEN as usize - 1;
    broken[last] = 0xFF;
    assert!(format::reseal(&mut broken).is_some());
    let broken_directory = Directory::parse(&broken, COLUMN, 38).expect("parse");
    assert_eq!(broken_directory.lookup(&[Edge::Field("dense")]), None);
    assert_eq!(
        broken_directory.lookup(&[Edge::Field("sparse")]),
        Some(vec![3..4, 30..31])
    );
    assert_eq!(
        broken_directory.lookup(&[Edge::Field("one")]),
        one_range(3..4)
    );

    let mut broken = blob.clone();
    broken[postings_at] ^= 0xFF;
    let broken_directory = Directory::parse(&broken, COLUMN, 38).expect("parse");
    assert!(!broken_directory.has_postings());
    assert_eq!(broken_directory.lookup(&[Edge::Field("dense")]), None);
    assert_eq!(broken_directory.lookup(&[Edge::Field("sparse")]), None);
    assert_eq!(
        broken_directory.lookup(&[Edge::Field("one")]),
        one_range(3..4)
    );
    assert_eq!(
        broken_directory.lookup(&[Edge::Field("missing")]),
        Some(Vec::new())
    );
}

#[test]
fn corrupted_bytes_never_return_wrong_ranges() {
    let corpus = random_corpus(31, 16, 4);
    let blob = corpus.blob();
    let paths = corpus.paths();
    let expected: Vec<Vec<Range<u64>>> = paths.iter().map(|path| corpus.expected(path)).collect();
    for index in 0..blob.len() {
        for mask in [0xFFu8, 0x01] {
            let mut corrupted = blob.clone();
            corrupted[index] ^= mask;
            let Some(directory) = Directory::parse(&corrupted, COLUMN, corpus.total_rows()) else {
                continue;
            };
            for (path, expected) in paths.iter().zip(&expected) {
                if let Some(answer) = directory.lookup(&edges(path)) {
                    assert_eq!(&answer, expected, "byte {index} mask {mask}: {path:?}");
                }
            }
        }
    }
}

#[test]
fn the_directory_can_be_read_before_the_postings() {
    let mut rows = vec![Vec::new(); 12];
    for row in rows.iter_mut().take(8) {
        row.push(field("dense"));
    }
    rows[9] = vec![field("single")];
    let corpus = Corpus::new(4, rows);
    let blob = corpus.blob();
    let whole = Directory::parse(&blob, COLUMN, corpus.total_rows()).expect("parse");
    let layout = whole.layout();
    assert_eq!(layout.header, 0..format::HEADER_LEN);
    assert_eq!(layout.postings.end, blob.len());
    assert!(!layout.postings.is_empty());

    let prefix = &blob[..layout.postings.start];
    for end in layout.postings.start..layout.postings.end {
        assert!(Directory::parse(&blob[..end], COLUMN, corpus.total_rows()).is_none());
    }
    let mut staged =
        Directory::parse_prefix(prefix, COLUMN, corpus.total_rows()).expect("parse prefix");
    assert!(!staged.has_postings());
    // The node table alone proves absence, and the all and single postings are
    // inlined in it, so only the dense encodings still need a body.
    assert_eq!(staged.lookup(&[Edge::Field("missing")]), Some(Vec::new()));
    assert_eq!(staged.lookup(&[Edge::Field("single")]), one_range(8..12));
    assert_eq!(staged.lookup(&[Edge::Field("dense")]), None);
    let paths = corpus.paths();
    for path in &paths {
        if let Some(answer) = staged.lookup(&edges(path)) {
            assert_eq!(Some(answer), whole.lookup(&edges(path)), "path {path:?}");
        }
    }

    assert!(staged.attach_postings(&blob[layout.postings.clone()]));
    for path in &paths {
        assert_eq!(
            staged.lookup(&edges(path)),
            whole.lookup(&edges(path)),
            "path {path:?}"
        );
    }

    let mut corrupt = blob[layout.postings.clone()].to_vec();
    if let Some(last) = corrupt.last_mut() {
        *last ^= 0xFF;
        let mut staged =
            Directory::parse_prefix(prefix, COLUMN, corpus.total_rows()).expect("parse prefix");
        assert!(!staged.attach_postings(&corrupt));
        assert!(!staged.attach_postings(&blob[layout.postings.start..layout.postings.end - 1]));
    }
}

#[test]
fn inspect_accounts_for_every_byte() {
    let corpus = random_corpus(51, 30, 4);
    let blob = corpus.blob();
    let stats = inspect(&blob).expect("inspect");
    assert_eq!(stats.format_version, FORMAT_VERSION);
    assert_eq!(stats.column_id, COLUMN);
    assert_eq!(
        stats.header_bytes + stats.dict_bytes + stats.node_table_bytes + stats.postings_bytes,
        stats.blob_bytes
    );
    assert_eq!(stats.blob_bytes, blob.len());
    let shared = stats.shared_nodes as u64 + stats.unique_postings as u64;
    assert_eq!(shared, stats.node_count as u64 - 1);
    assert!(stats.unique_posting_bytes <= stats.postings_bytes as u64);
    assert!(stats.field_count >= 1);
}

#[test]
fn a_random_corpus_round_trips() {
    let corpus = random_corpus(61, 19, 4);
    let whole = corpus.blob();
    corpus.check(&whole);
}

#[test]
fn serializer_rejects_a_broken_description() {
    let out = OutBlob {
        column_id: COLUMN,
        granularity: 4,
        total_rows: 4,
        dict_keys: Vec::new(),
        nodes: vec![OutNode {
            kind: format::NODE_ROOT,
            key: 0,
            first_child: 1,
            child_count: 1,
            segments: Vec::new(),
        }],
    };
    assert!(serialize(&out).is_none());

    let out = OutBlob {
        column_id: COLUMN,
        granularity: 4,
        total_rows: 4,
        dict_keys: vec![b"a"],
        nodes: vec![
            OutNode {
                kind: format::NODE_ROOT,
                key: 0,
                first_child: 1,
                child_count: 1,
                segments: Vec::new(),
            },
            OutNode {
                kind: format::NODE_FIELD,
                key: 0,
                first_child: 2,
                child_count: 0,
                segments: vec![4],
            },
        ],
    };
    assert!(serialize(&out).is_none());
}

#[test]
fn append_directory_merges_postings_and_continues_a_partial_segment() {
    let granularity = 2;
    let prefix = vec![
        vec![
            field("a"),
            vec![Step::Field("a".to_owned()), Step::Field("b".to_owned())],
        ],
        Vec::new(),
        vec![field("c")],
        Vec::new(),
    ];
    let suffix = vec![
        vec![field("a"), field("b")],
        Vec::new(),
        vec![
            field("a"),
            vec![Step::Field("a".to_owned()), Step::Field("b".to_owned())],
            field("c"),
        ],
    ];
    let suffix_blob = Corpus::new(granularity, suffix.clone()).blob();
    let suffix_directory =
        Directory::parse(&suffix_blob, COLUMN, suffix.len() as u64).expect("suffix directory");
    let mut builder = Builder::new(COLUMN, granularity, BUDGET).expect("builder");
    push_rows(&mut builder, &prefix);
    assert!(builder.append_directory(&suffix_directory));
    assert_eq!(builder.current_segment(), Some(3));

    // Finish the partial tail segment, which realigns the builder at a segment
    // boundary and lets another directory follow.
    assert!(builder.child(0, Edge::Field("a")).is_some());
    assert!(builder.child(0, Edge::Field("d")).is_some());
    assert!(builder.finish_row());
    let tail = vec![vec![field("b")], vec![field("d")]];
    let tail_blob = Corpus::new(granularity, tail.clone()).blob();
    let tail_directory =
        Directory::parse(&tail_blob, COLUMN, tail.len() as u64).expect("tail directory");
    assert!(builder.append_directory(&tail_directory));
    let blob = builder.finish().expect("blob");

    let mut combined = prefix;
    combined.extend(suffix);
    combined.push(vec![field("a"), field("d")]);
    combined.extend(tail);
    let corpus = Corpus::new(granularity, combined);
    corpus.check(&blob);
    let directory = Directory::parse(&blob, COLUMN, corpus.total_rows()).expect("parse");
    assert_eq!(directory.segment_count(), 5);
    assert_eq!(
        directory.lookup(&[Edge::Field("a"), Edge::Field("b")]),
        Some(vec![0..2, 6..8])
    );
}

#[test]
fn append_directory_preserves_sparse_segments_without_walking_empty_segments() {
    // Three billion segments with two sparse postings: an implementation that
    // walks the segment range or empty segments would not finish promptly.
    let rows = 3_000_000_000u64;
    let out = OutBlob {
        column_id: COLUMN,
        granularity: 1,
        total_rows: rows,
        dict_keys: vec![b"a"],
        nodes: vec![
            OutNode {
                kind: format::NODE_ROOT,
                key: 0,
                first_child: 1,
                child_count: 1,
                segments: Vec::new(),
            },
            OutNode {
                kind: format::NODE_FIELD,
                key: 0,
                first_child: 2,
                child_count: 0,
                segments: vec![7, rows as u32 - 1],
            },
        ],
    };
    let blob = serialize(&out).expect("blob");
    let directory = Directory::parse(&blob, COLUMN, rows).expect("parse");
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    assert!(builder.append_directory(&directory));
    let blob = builder.finish().expect("blob");
    let directory = Directory::parse(&blob, COLUMN, rows).expect("parse");
    assert_eq!(directory.segment_count(), rows as u32);
    assert_eq!(
        directory.lookup(&[Edge::Field("a")]),
        Some(vec![7..8, (rows - 1)..rows])
    );
}

#[test]
fn append_directory_is_abandoned_when_the_budget_cannot_hold_its_postings() {
    let rows = vec![vec![field("a")]; 1_000];
    let blob = Corpus::new(1, rows).blob();
    let directory = Directory::parse(&blob, COLUMN, 1_000).expect("parse");
    let mut builder = Builder::new(COLUMN, 1, 1024).expect("builder");
    assert!(!builder.append_directory(&directory));
    let outcome = builder.into_outcome();
    assert_eq!(outcome.stats.abandoned, Some(AbandonReason::BudgetExceeded));
    assert!(outcome.stats.peak_memory > outcome.stats.budget);
    assert!(outcome.blob.is_none());
}

#[test]
fn append_directory_releases_postings_when_capacity_growth_exceeds_budget() {
    // 1,025 entries fit the budget, but the next allocation holds 2,048.
    let blob = Corpus::new(1, vec![vec![field("a")]; 1_025]).blob();
    let directory = Directory::parse(&blob, COLUMN, 1_025).expect("parse");
    let mut builder = Builder::new(COLUMN, 1, 6 * 1024).expect("builder");
    assert!(!builder.append_directory(&directory));
    assert_eq!(builder.abandoned(), Some(AbandonReason::BudgetExceeded));
    assert_eq!(builder.memory_usage(), std::mem::size_of::<Builder>());
    assert!(builder.into_outcome().blob.is_none());
}

#[test]
fn append_directory_rejects_a_different_identity_or_an_unaligned_builder() {
    let granularity = 2;
    let directory_blob = Corpus::new(granularity, vec![vec![field("a")]; 2]).blob();
    let directory =
        Directory::parse(&directory_blob, COLUMN, 2).expect("directory of the same column");

    let other_column_blob = {
        let mut builder = Builder::new(COLUMN + 1, granularity, BUDGET).expect("builder");
        assert!(builder.child(0, Edge::Field("a")).is_some());
        assert!(builder.finish_row());
        builder.finish().expect("blob")
    };
    let other_column = Directory::parse(&other_column_blob, COLUMN + 1, 1).expect("other column");
    let mut builder = Builder::new(COLUMN, granularity, BUDGET).expect("builder");
    assert!(!builder.append_directory(&other_column));
    assert_eq!(builder.abandoned(), Some(AbandonReason::BlobTooLarge));
    assert!(builder.finish().is_none());

    let other_granularity_blob = {
        let mut builder = Builder::new(COLUMN, 3, BUDGET).expect("builder");
        assert!(builder.child(0, Edge::Field("a")).is_some());
        assert!(builder.finish_row());
        builder.finish().expect("blob")
    };
    let other_granularity =
        Directory::parse(&other_granularity_blob, COLUMN, 1).expect("other granularity");
    let mut builder = Builder::new(COLUMN, granularity, BUDGET).expect("builder");
    assert!(!builder.append_directory(&other_granularity));
    assert_eq!(builder.abandoned(), Some(AbandonReason::BlobTooLarge));
    assert!(builder.finish().is_none());

    let mut builder = Builder::new(COLUMN, granularity, BUDGET).expect("builder");
    assert!(builder.finish_row());
    assert!(!builder.append_directory(&directory));
    assert_eq!(builder.abandoned(), Some(AbandonReason::BlobTooLarge));
    assert!(builder.finish().is_none());
}

#[test]
fn append_directory_rejects_corrupt_and_incomplete_postings() {
    let mut rows = vec![Vec::new(); 12];
    for row in rows.iter_mut().take(6) {
        row.push(field("dense"));
    }
    rows[3].push(field("one"));
    rows[7].push(field("sparse"));
    rows[11].push(field("sparse"));
    let corpus = Corpus::new(1, rows);
    let blob = corpus.blob();
    let directory = Directory::parse(&blob, COLUMN, 12).expect("parse");
    let dense = node_record(&blob, node_for(&blob, &directory, "dense"));
    assert_eq!(dense.posting, format::POSTING_BITSET);
    let header = format::parse_header(&blob).expect("header");
    let postings_at = header.postings_offset as usize;

    let mut broken = blob.clone();
    *broken.last_mut().expect("byte") ^= 0xFF;
    let incomplete = Directory::parse(&broken, COLUMN, 12).expect("parse incomplete");
    assert!(!incomplete.has_postings());
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    assert!(!builder.append_directory(&incomplete));
    assert_eq!(builder.abandoned(), Some(AbandonReason::BlobTooLarge));
    assert!(builder.finish().is_none());

    let mut broken = blob.clone();
    let last_payload_byte = postings_at + (dense.post_offset + dense.post_len) as usize - 1;
    broken[last_payload_byte] ^= 0xFF;
    assert!(format::reseal(&mut broken).is_some());
    let bad_checksum = Directory::parse(&broken, COLUMN, 12).expect("parse bad checksum");
    assert!(bad_checksum.has_postings());
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    assert!(!builder.append_directory(&bad_checksum));
    assert_eq!(builder.abandoned(), Some(AbandonReason::BlobTooLarge));
    assert!(builder.finish().is_none());

    let mut empty = blob.clone();
    let body = postings_at + dense.post_offset as usize;
    let payload = body + format::POSTING_CRC_LEN as usize;
    let payload_len = dense.post_len as usize - format::POSTING_CRC_LEN as usize;
    empty[payload..payload + payload_len].fill(0);
    let crc = crc32fast::hash(&empty[payload..payload + payload_len]);
    empty[body..payload].copy_from_slice(&crc.to_le_bytes());
    assert!(format::reseal(&mut empty).is_some());
    let empty_bitset = Directory::parse(&empty, COLUMN, 12).expect("parse empty bitset");
    assert!(empty_bitset.has_postings());
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    assert!(!builder.append_directory(&empty_bitset));
    assert_eq!(builder.abandoned(), Some(AbandonReason::BlobTooLarge));
    assert!(builder.finish().is_none());
}

#[test]
fn append_directory_rejects_a_child_posting_outside_its_parent() {
    let rows = vec![
        vec![
            field("a"),
            vec![Step::Field("a".to_owned()), Step::Field("b".to_owned())],
        ],
        vec![field("z")],
    ];
    let blob = Corpus::new(1, rows).blob();
    let directory = Directory::parse(&blob, COLUMN, 2).expect("parse");
    let child = node_for(&blob, &directory, "b");
    let mut record = node_record(&blob, child);
    assert_eq!(record.kind, format::NODE_FIELD);
    record.posting = format::POSTING_SINGLE;
    record.post_offset = 1;
    record.post_len = 0;
    let mut broken = blob.clone();
    write_node_record(&mut broken, child, &record);
    assert!(format::reseal(&mut broken).is_some());
    let directory = Directory::parse(&broken, COLUMN, 2).expect("parse contradictory");
    assert_eq!(
        directory.lookup(&[Edge::Field("a"), Edge::Field("b")]),
        None
    );
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    assert!(!builder.append_directory(&directory));
    assert_eq!(builder.abandoned(), Some(AbandonReason::BlobTooLarge));
    assert!(builder.finish().is_none());
}

#[test]
fn append_directory_rejects_row_and_segment_overflow() {
    let rows = u64::from(u32::MAX);
    let out = OutBlob {
        column_id: COLUMN,
        granularity: 1,
        total_rows: rows,
        dict_keys: Vec::new(),
        nodes: vec![OutNode {
            kind: format::NODE_ROOT,
            key: 0,
            first_child: 1,
            child_count: 0,
            segments: Vec::new(),
        }],
    };
    let blob = serialize(&out).expect("blob");
    let directory = Directory::parse(&blob, COLUMN, rows).expect("parse");
    let mut builder = Builder::new(COLUMN, 1, BUDGET).expect("builder");
    assert!(builder.append_directory(&directory));

    let one_blob = Corpus::new(1, vec![vec![field("a")]]).blob();
    let one = Directory::parse(&one_blob, COLUMN, 1).expect("parse one row");
    assert!(!builder.append_directory(&one));
    assert_eq!(builder.abandoned(), Some(AbandonReason::RowOverflow));
    assert!(builder.finish().is_none());
}

#[test]
fn finish_prefix_drops_truncated_segments_and_empty_nodes() {
    let granularity = 4;
    let rows = vec![
        vec![
            field("keep"),
            vec![
                Step::Field("keep".to_owned()),
                Step::Field("child".to_owned()),
            ],
        ],
        vec![field("keep")],
        vec![field("keep")],
        vec![field("keep")],
        vec![
            field("drop"),
            vec![
                Step::Field("drop".to_owned()),
                Step::Field("child".to_owned()),
            ],
            vec![
                Step::Field("drop".to_owned()),
                Step::Field("child".to_owned()),
                Step::Field("only".to_owned()),
            ],
        ],
        vec![field("drop")],
        Vec::new(),
        Vec::new(),
    ];
    let mut builder = Builder::new(COLUMN, granularity, BUDGET).expect("builder");
    push_rows(&mut builder, &rows);
    let blob = builder.finish_prefix(4).expect("prefix blob");
    let directory = Directory::parse(&blob, COLUMN, 4).expect("parse prefix");
    assert_eq!(directory.total_rows(), 4);
    assert_eq!(directory.segment_count(), 1);
    assert_eq!(directory.lookup(&[Edge::Field("keep")]), one_range(0..4));
    assert_eq!(
        directory.lookup(&[Edge::Field("keep"), Edge::Field("child")]),
        one_range(0..4)
    );
    assert_eq!(directory.lookup(&[Edge::Field("drop")]), Some(Vec::new()));
    assert_eq!(
        directory.lookup(&[Edge::Field("drop"), Edge::Field("child")]),
        Some(Vec::new())
    );
    let stats = inspect(&blob).expect("inspect");
    assert_eq!(stats.node_count, 3);
}

#[test]
fn finish_prefix_truncates_an_appended_directory() {
    let granularity = 4;
    let prefix = vec![vec![field("before")]; 4];
    let suffix = vec![vec![field("after")], Vec::new(), Vec::new(), Vec::new()];
    let suffix_blob = Corpus::new(granularity, suffix).blob();
    let suffix_directory =
        Directory::parse(&suffix_blob, COLUMN, 4).expect("parse suffix directory");
    let mut builder = Builder::new(COLUMN, granularity, BUDGET).expect("builder");
    push_rows(&mut builder, &prefix);
    assert!(builder.append_directory(&suffix_directory));
    let blob = builder.finish_prefix(4).expect("rollover prefix");
    let directory = Directory::parse(&blob, COLUMN, 4).expect("parse prefix");
    assert_eq!(directory.lookup(&[Edge::Field("before")]), one_range(0..4));
    assert_eq!(directory.lookup(&[Edge::Field("after")]), Some(Vec::new()));
    let stats = inspect(&blob).expect("inspect");
    assert_eq!(stats.node_count, 2);
}

#[test]
fn finish_prefix_keeps_a_partial_last_segment() {
    let granularity = 4;
    let mut rows = vec![Vec::new(); 10];
    rows[0] = vec![field("early")];
    rows[9] = vec![field("tail")];
    let build = || {
        let mut builder = Builder::new(COLUMN, granularity, BUDGET).expect("builder");
        push_rows(&mut builder, &rows);
        builder
    };

    let blob = build().finish_prefix(9).expect("prefix of nine rows");
    let directory = Directory::parse(&blob, COLUMN, 9).expect("parse prefix");
    assert_eq!(directory.segment_count(), 3);
    assert_eq!(directory.lookup(&[Edge::Field("early")]), one_range(0..4));
    assert_eq!(directory.lookup(&[Edge::Field("tail")]), one_range(8..9));

    let blob = build().finish_prefix(8).expect("prefix of eight rows");
    let directory = Directory::parse(&blob, COLUMN, 8).expect("parse prefix");
    assert_eq!(directory.segment_count(), 2);
    assert_eq!(directory.lookup(&[Edge::Field("tail")]), Some(Vec::new()));
}

#[test]
fn finish_prefix_rejects_out_of_range_rows() {
    let rows = vec![vec![field("a")]; 2];
    let build = || {
        let mut builder = Builder::new(COLUMN, 4, BUDGET).expect("builder");
        push_rows(&mut builder, &rows);
        builder
    };
    assert!(build().finish_prefix(0).is_none());
    assert!(build().finish_prefix(3).is_none());
    assert!(build().finish_prefix(2).is_some());

    let mut builder = Builder::new(COLUMN, 4, BUDGET).expect("builder");
    assert!(builder.child(1, Edge::Field("a")).is_none());
    assert!(builder.finish_prefix(1).is_none());
}
