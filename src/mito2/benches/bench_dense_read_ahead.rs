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

use criterion::{Criterion, criterion_group, criterion_main};
use mito2::test_util::bench_util::DenseReadAheadBench;

fn bench_dense_read_ahead(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("dense_read_ahead");
    for (name, scattered) in [("sequential", false), ("scattered", true)] {
        let workload = runtime.block_on(DenseReadAheadBench::new(scattered));
        group.bench_function(name, |b| b.to_async(&runtime).iter(|| workload.read()));
    }
    group.finish();
}

criterion_group!(benches, bench_dense_read_ahead);
criterion_main!(benches);
