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

//! Exercise the public state merge methods as a downstream crate would.

use common_sketch::SketchState;
use common_sketch::frequencies::FrequentItemsState;
use common_sketch::hll::{HllState, HllValue};
use common_sketch::kll::{KllState, OrderedValue};

fn merge_encoded<S: SketchState>(target: &mut S, bytes: &[u8]) -> common_sketch::Result<()> {
    target.merge(&S::decode(bytes)?)
}

#[test]
fn merge_hll_states() {
    let mut left = HllState::new(14).unwrap();
    let mut right = HllState::new(14).unwrap();
    left.update_repeated(HllValue::Encoded(b"key"), 0).unwrap();
    right
        .update_repeated(HllValue::Encoded(b"key"), 20)
        .unwrap();
    merge_encoded(&mut left, &right.encode().unwrap()).unwrap();
    assert_eq!(left.estimate().round(), 1.0);
    assert!(left.merge(&HllState::new(10).unwrap()).is_err());
}

#[test]
fn merge_kll_states() {
    let mut left = KllState::new(64).unwrap();
    let mut right = KllState::new(64).unwrap();
    left.update_repeated(OrderedValue([1].into()), 2).unwrap();
    right.update_repeated(OrderedValue([3].into()), 3).unwrap();

    merge_encoded(&mut left, &right.encode().unwrap()).unwrap();
    let merged = KllState::decode(&left.encode().unwrap()).unwrap();
    assert_eq!(merged.total_weight(), 5);
    assert_eq!(
        merged.quantile(0.0).unwrap(),
        Some(OrderedValue([1].into()))
    );
    assert_eq!(
        merged.quantile(0.5).unwrap(),
        Some(OrderedValue([3].into()))
    );
}

#[test]
fn merge_frequency_states() {
    let mut left = FrequentItemsState::new(64).unwrap();
    let mut right = FrequentItemsState::new(64).unwrap();
    let a = b"a";
    let b = b"b";
    left.update_repeated(a, 2).unwrap();
    right.update_repeated(a, 3).unwrap();
    right.update_repeated(b, 4).unwrap();

    merge_encoded(&mut left, &right.encode().unwrap()).unwrap();
    let merged = FrequentItemsState::decode(&left.encode().unwrap()).unwrap();
    assert_eq!(merged.total_weight(), 9);
    for (key, count) in [(a, 5), (b, 4)] {
        assert_eq!(merged.bounds(key), (count, count));
    }
}

#[test]
fn overflowing_frequency_merge_preserves_the_accumulator() {
    let mut state = FrequentItemsState::new(64).unwrap();
    state.update_repeated(b"key", u64::MAX).unwrap();
    let mut extra = FrequentItemsState::new(64).unwrap();
    extra.update_repeated(b"key", 1).unwrap();
    assert!(state.merge(&extra).is_err());
    assert!(state.update_repeated(b"key", 1).is_err());
    assert_eq!(state.bounds(b"key"), (u64::MAX, u64::MAX));
}
