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

//! Compares the two TSID generators the write paths use, over the same label sets:
//! - `fxhash`: `mito_codec::row_converter::TsidGenerator`, used by every storage format
//!   except Narthex.
//! - `narthex_xxh3`: `mito_codec::tsid::NarthexTsidGenerator` (XXH3-128, low 64 bits),
//!   used by Narthex.
//!
//! The slow-path group re-hashes the tag names of each row, which is what both generators
//! do when a label is null.

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use mito_codec::row_converter::TsidGenerator;
use mito_codec::tsid::NarthexTsidGenerator;

/// Label name hash of the FxHash generator.
fn fxhash_label_name_hash(labels: &[(&str, &str)]) -> u64 {
    let mut names = TsidGenerator::default();
    for (name, _) in labels {
        names.write_str(black_box(name));
    }
    names.finish()
}

/// Label name hash of the Narthex XXH3-128 generator.
fn xxh3_label_name_hash(labels: &[(&str, &str)]) -> u64 {
    NarthexTsidGenerator::label_name_hash(labels.iter().map(|(name, _)| *name))
}

fn tsid_benches(c: &mut Criterion, group_name: &str, labels: &[(&'static str, &'static str)]) {
    let mut group = c.benchmark_group(group_name);

    let fx_name_hash = fxhash_label_name_hash(labels);
    let xxh3_name_hash = xxh3_label_name_hash(labels);

    group.bench_function("fxhash", |b| {
        b.iter(|| {
            let mut tsid_gen = TsidGenerator::new(black_box(fx_name_hash));
            for (_, value) in labels {
                tsid_gen.write_str(black_box(value));
            }
            black_box(tsid_gen.finish())
        })
    });

    group.bench_function("narthex_xxh3", |b| {
        let mut tsid_gen = NarthexTsidGenerator::new();
        b.iter(|| {
            tsid_gen.start_with_label_name_hash(black_box(xxh3_name_hash));
            for (_, value) in labels {
                tsid_gen.write_str(black_box(value));
            }
            black_box(tsid_gen.finish())
        })
    });

    group.finish();
}

fn bench_tsid_generator_small(c: &mut Criterion) {
    tsid_benches(
        c,
        "tsid_generator_small_2_labels",
        &[("namespace", "greptimedb"), ("host", "127.0.0.1")],
    );
}

fn bench_tsid_generator_medium(c: &mut Criterion) {
    tsid_benches(
        c,
        "tsid_generator_medium_5_labels",
        &[
            ("namespace", "greptimedb"),
            ("host", "127.0.0.1"),
            ("region", "us-west-2"),
            ("env", "production"),
            ("service", "api"),
        ],
    );
}

fn bench_tsid_generator_large(c: &mut Criterion) {
    tsid_benches(
        c,
        "tsid_generator_large_10_labels",
        &[
            ("namespace", "greptimedb"),
            ("host", "127.0.0.1"),
            ("region", "us-west-2"),
            ("env", "production"),
            ("service", "api"),
            ("version", "v1.0.0"),
            ("cluster", "cluster-1"),
            ("dc", "dc1"),
            ("rack", "rack-1"),
            ("pod", "pod-123"),
        ],
    );
}

fn bench_tsid_generator_slow_path(c: &mut Criterion) {
    // Simulate slow path: some labels have null values (empty strings)
    let labels_with_nulls = vec![
        ("namespace", "greptimedb"),
        ("host", "127.0.0.1"),
        ("region", ""), // null
        ("env", "production"),
    ];

    let mut group = c.benchmark_group("tsid_generator_slow_path_with_nulls");

    group.bench_function("fxhash_slow_path", |b| {
        b.iter(|| {
            let mut names = TsidGenerator::default();
            for (name, value) in &labels_with_nulls {
                if !value.is_empty() {
                    names.write_str(black_box(name));
                }
            }
            let mut tsid_gen = TsidGenerator::new(names.finish());
            for (_, value) in &labels_with_nulls {
                if !value.is_empty() {
                    tsid_gen.write_str(black_box(value));
                }
            }
            black_box(tsid_gen.finish())
        })
    });

    group.bench_function("narthex_xxh3_slow_path", |b| {
        let mut names = NarthexTsidGenerator::new();
        let mut tsid_gen = NarthexTsidGenerator::new();
        b.iter(|| {
            names.clear();
            for (name, value) in &labels_with_nulls {
                if !value.is_empty() {
                    names.write_str(black_box(name));
                }
            }
            tsid_gen.start_with_label_name_hash(names.finish());
            for (_, value) in &labels_with_nulls {
                if !value.is_empty() {
                    tsid_gen.write_str(black_box(value));
                }
            }
            black_box(tsid_gen.finish())
        })
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_tsid_generator_small,
    bench_tsid_generator_medium,
    bench_tsid_generator_large,
    bench_tsid_generator_slow_path
);
criterion_main!(benches);
