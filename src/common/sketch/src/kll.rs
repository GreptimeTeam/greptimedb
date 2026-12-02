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

//! KLL quantiles over the column's order-preserving value encoding.

use std::sync::Arc;

use datasketches::codec::{SketchBytes, SketchSlice};
use datasketches::common::SearchCriteria;
use datasketches::error::Error as DataSketchesError;
use datasketches::kll::{KllSketch, KllValue, SortedView};
use snafu::ResultExt;

use crate::error::InvalidInputSnafu;
use crate::{Result, SketchState, check_weight, value};

/// Encoded column value ordered lexicographically. Weighted samples share their bytes.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct OrderedValue(pub Arc<[u8]>);

/// Quantile state over order-preserving encoded keys.
#[derive(Debug)]
pub struct KllState(KllSketch<OrderedValue>);

/// An immutable sorted snapshot for repeated rank queries.
pub struct KllRankView(SortedView<OrderedValue>);

impl KllRankView {
    /// Fraction of the snapshot's weight strictly below the provided key.
    pub fn rank(&self, value: &OrderedValue) -> Option<f64> {
        self.0.rank(value, SearchCriteria::Exclusive)
    }

    /// Total non-null weight captured in this snapshot.
    pub fn total_weight(&self) -> u64 {
        self.0.total_weight()
    }
}

impl KllState {
    /// Builds a sorted snapshot once for repeated rank queries.
    pub fn sorted_view(&self) -> KllRankView {
        KllRankView(self.0.sorted_view())
    }

    /// Creates an empty state with the requested KLL capacity.
    pub fn new(capacity: u16) -> Result<Self> {
        KllSketch::new(capacity)
            .map(Self)
            .map_err(Into::into)
            .context(InvalidInputSnafu)
    }

    /// Configured compactor capacity.
    pub fn capacity(&self) -> u16 {
        self.0.k()
    }

    /// Total represented weight.
    pub fn total_weight(&self) -> u64 {
        self.0.total_weight()
    }

    /// Number of keys currently retained in the compactors.
    pub fn num_retained(&self) -> usize {
        self.0.num_retained()
    }

    /// Inclusive quantile at a rank in [0, 1], or None for an empty state.
    pub fn quantile(&self, rank: f64) -> Result<Option<OrderedValue>> {
        self.0
            .quantile(rank, SearchCriteria::Inclusive)
            .map_err(Into::into)
            .context(InvalidInputSnafu)
    }

    /// Fraction of total weight strictly below the provided key.
    pub fn rank(&self, value: &OrderedValue) -> Option<f64> {
        self.0.rank(value, SearchCriteria::Exclusive)
    }

    /// Smallest observed key.
    pub fn min_item(&self) -> Option<&OrderedValue> {
        self.0.min_item()
    }

    /// Largest observed key.
    pub fn max_item(&self) -> Option<&OrderedValue> {
        self.0.max_item()
    }
}

impl SketchState for KllState {
    type Input<'a> = OrderedValue;

    #[inline]
    fn update_repeated(&mut self, value: OrderedValue, weight: u64) -> Result<()> {
        check_weight(self.total_weight(), weight)?;
        self.0.update_with_weight(value, weight);
        Ok(())
    }

    #[inline]
    fn merge(&mut self, other: &Self) -> Result<()> {
        check_weight(self.total_weight(), other.total_weight())?;
        self.0.merge(&other.0);
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.0.serialize())
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        KllSketch::deserialize(bytes)
            .map(Self)
            .map_err(Into::into)
            .context(InvalidInputSnafu)
    }
}

impl KllValue for OrderedValue {
    const MIN_SERIALIZED_SIZE: usize = size_of::<u64>();

    fn serialized_size(value: &Self) -> usize {
        Self::MIN_SERIALIZED_SIZE + value.0.len()
    }

    fn serialize(value: &Self, output: &mut SketchBytes) {
        value::write_item(&value.0, output);
    }

    fn deserialize(input: &mut SketchSlice<'_>) -> std::result::Result<Self, DataSketchesError> {
        value::read_item(input).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weighted_samples_share_the_input_bytes() {
        let bytes: Arc<[u8]> = vec![42; 1024].into();
        let mut state = KllState::new(64).unwrap();
        state
            .update_repeated(OrderedValue(Arc::clone(&bytes)), 64)
            .unwrap();
        assert_eq!(state.num_retained(), 64);
        for rank in [0.0, 0.5, 1.0] {
            let sample = state.quantile(rank).unwrap().unwrap();
            assert!(Arc::ptr_eq(&sample.0, &bytes));
        }
    }

    #[test]
    fn restores_weighted_ordered_values() {
        let mut state = KllState::new(64).unwrap();
        for (bytes, weight) in [(b"a".as_slice(), 1), (b"a\0b", 3)] {
            state
                .update_repeated(OrderedValue(bytes.into()), weight)
                .unwrap();
        }
        let restored = KllState::decode(&state.encode().unwrap()).unwrap();
        assert_eq!(restored.total_weight(), 4);
        assert_eq!(
            restored.quantile(0.5).unwrap(),
            Some(OrderedValue(b"a\0b".as_slice().into()))
        );
    }
}
