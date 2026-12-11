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

//! Each baseline replicates one concrete implementation, so results stay comparable:
//! - `fxhash_*`: the `mito_codec::row_converter::TsidGenerator` that every non-Narthex write
//!   path uses (`FxHasher`; the fast path mirrors `batch_modifier::compute_tsid_array`, the
//!   slow path its per-row name re-hash).
//! - `narthex_xxh3_*`: the `mito_codec::tsid::NarthexTsidGenerator` (XXH3-128, low 64 bits)
//!   that Narthex data regions use.

use std::hash::Hasher;
use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use fxhash::FxHasher;
use mito_codec::tsid::{DEFAULT_TSID_HASH_SEED, NarthexTsidGenerator};
use twox_hash::XxHash3_128;

const TAG_TERMINATOR: u8 = 0xff;

/// Non-Narthex TSID generator using fxhash::FxHasher
/// Fast path: pre-computes label name hash, only hashes values
struct FxHashTsidGenerator {
    hasher: FxHasher,
}

impl FxHashTsidGenerator {
    fn new() -> Self {
        Self {
            hasher: FxHasher::default(),
        }
    }

    fn new_with_label_name_hash(label_name_hash: u64) -> Self {
        let mut hasher = FxHasher::default();
        hasher.write_u64(label_name_hash);
        Self { hasher }
    }

    /// Writes a label value to the generator.
    fn write_str(&mut self, value: &str) {
        self.hasher.write(value.as_bytes());
        self.hasher.write_u8(0xff);
    }

    /// Generates a new TSID.
    fn finish(&mut self) -> u64 {
        self.hasher.finish()
    }
}

/// Label name hash of the FxHash implementation: one `FxHasher` over every name
/// followed by `0xff`.
fn fxhash_label_name_hash(labels: &[(&str, &str)]) -> u64 {
    let mut hasher = FxHashTsidGenerator::new();
    for (name, _) in labels {
        hasher.write_str(black_box(name));
    }
    hasher.finish()
}

/// Label name hash of the Narthex XXH3-128 implementation.
fn xxh3_label_name_hash(labels: &[(&str, &str)]) -> u64 {
    NarthexTsidGenerator::label_name_hash(labels.iter().map(|(name, _)| *name))
}

/// Streams the preimage into XXH3-128 (`with_seed`/`write`/`finish_128`) instead of
/// building it, so it pays a hasher setup per TSID.
fn streaming_tsid(label_name_hash: u64, values: impl Iterator<Item = &'static str>) -> u64 {
    let mut hasher = XxHash3_128::with_seed(DEFAULT_TSID_HASH_SEED);
    hasher.write(&label_name_hash.to_le_bytes());
    for value in values {
        hasher.write(value.as_bytes());
        hasher.write(&[TAG_TERMINATOR]);
    }
    // The TSID is the low 64 bits of the 128 bits digest.
    hasher.finish_128() as u64
}

fn tsid_benches(c: &mut Criterion, group_name: &str, labels: &[(&'static str, &'static str)]) {
    let mut group = c.benchmark_group(group_name);

    let fx_name_hash = fxhash_label_name_hash(labels);
    let xxh3_name_hash = xxh3_label_name_hash(labels);

    group.bench_function("fxhash_fast_path", |b| {
        b.iter(|| {
            let mut tsid_gen =
                FxHashTsidGenerator::new_with_label_name_hash(black_box(fx_name_hash));
            for (_, value) in labels {
                tsid_gen.write_str(black_box(value));
            }
            black_box(tsid_gen.finish())
        })
    });

    group.bench_function("narthex_xxh3_oneshot", |b| {
        let mut tsid_gen = NarthexTsidGenerator::new();
        b.iter(|| {
            tsid_gen.start_with_label_name_hash(black_box(xxh3_name_hash));
            for (_, value) in labels {
                tsid_gen.write_str(black_box(value));
            }
            black_box(tsid_gen.finish())
        })
    });

    group.bench_function("narthex_xxh3_streaming", |b| {
        b.iter(|| {
            black_box(streaming_tsid(
                black_box(xxh3_name_hash),
                labels.iter().map(|(_, value)| *value),
            ))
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

    let labels_all_non_null = vec![
        ("namespace", "greptimedb"),
        ("host", "127.0.0.1"),
        ("env", "production"),
    ];

    let mut group = c.benchmark_group("tsid_generator_slow_path_with_nulls");

    // FxHash slow path: recomputes label name hash
    group.bench_function("fxhash_slow_path", |b| {
        b.iter(|| {
            // Step 1: Compute label name hash for non-null labels
            let mut name_hasher = FxHashTsidGenerator::new();
            for (name, value) in &labels_with_nulls {
                if !value.is_empty() {
                    name_hasher.write_str(black_box(name));
                }
            }
            let label_name_hash = name_hasher.finish();

            // Step 2: Use label name hash and hash values
            let mut tsid_gen = FxHashTsidGenerator::new_with_label_name_hash(label_name_hash);
            for (_, value) in &labels_with_nulls {
                if !value.is_empty() {
                    tsid_gen.write_str(black_box(value));
                }
            }
            black_box(tsid_gen.finish())
        })
    });

    // FxHash fast path: pre-computed (for comparison)
    let fx_name_hash = fxhash_label_name_hash(&labels_all_non_null);
    group.bench_function("fxhash_fast_path_no_nulls", |b| {
        b.iter(|| {
            let mut tsid_gen =
                FxHashTsidGenerator::new_with_label_name_hash(black_box(fx_name_hash));
            for (_, value) in &labels_all_non_null {
                tsid_gen.write_str(black_box(value));
            }
            black_box(tsid_gen.finish())
        })
    });

    // Narthex slow path: recomputes the label name hash, reusing both generators.
    group.bench_function("narthex_xxh3_slow_path_oneshot", |b| {
        let mut name_gen = NarthexTsidGenerator::new();
        let mut tsid_gen = NarthexTsidGenerator::new();
        b.iter(|| {
            name_gen.clear();
            for (name, value) in &labels_with_nulls {
                if !value.is_empty() {
                    name_gen.write_str(black_box(name));
                }
            }
            tsid_gen.start_with_label_name_hash(name_gen.finish());
            for (_, value) in &labels_with_nulls {
                if !value.is_empty() {
                    tsid_gen.write_str(black_box(value));
                }
            }
            black_box(tsid_gen.finish())
        })
    });

    // Narthex slow path with the streaming hasher.
    group.bench_function("narthex_xxh3_slow_path_streaming", |b| {
        b.iter(|| {
            let mut name_hasher = XxHash3_128::with_seed(DEFAULT_TSID_HASH_SEED);
            for (name, value) in &labels_with_nulls {
                if !value.is_empty() {
                    name_hasher.write(black_box(name).as_bytes());
                    name_hasher.write(&[TAG_TERMINATOR]);
                }
            }
            let label_name_hash = name_hasher.finish_128() as u64;

            black_box(streaming_tsid(
                label_name_hash,
                labels_with_nulls
                    .iter()
                    .filter(|(_, value)| !value.is_empty())
                    .map(|(_, value)| *value),
            ))
        })
    });

    // Narthex fast path: pre-computed (for comparison)
    let xxh3_name_hash = xxh3_label_name_hash(&labels_all_non_null);
    group.bench_function("narthex_xxh3_fast_path_no_nulls", |b| {
        let mut tsid_gen = NarthexTsidGenerator::new();
        b.iter(|| {
            tsid_gen.start_with_label_name_hash(black_box(xxh3_name_hash));
            for (_, value) in &labels_all_non_null {
                tsid_gen.write_str(black_box(value));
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
