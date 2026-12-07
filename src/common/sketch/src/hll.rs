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

//! HLL++ states using the hash and binary encoding of the SQL hll aggregate.

use common_base::hash::FixedRandomState;
use hyperloglogplus::{HyperLogLog, HyperLogLogPlus};
use snafu::ResultExt;

use crate::error::InvalidInputSnafu;
use crate::{Error, Result, SketchState};

/// Hash input for the historical SQL string hash or a canonical non-string value.
pub enum HllValue<'a> {
    /// A UTF-8 string as observed by SQL hll.
    String(&'a str),
    /// An order-preserving encoded non-string column value.
    Encoded(&'a [u8]),
}

/// A distinct-count accumulator. Its encoded representation is the original
/// SQL HLL++ state, including the precision used by the producer.
#[derive(Debug)]
pub struct HllState(HyperLogLogPlus<String, FixedRandomState>);

impl HllState {
    /// Creates an empty accumulator with the requested register precision.
    pub fn new(precision: u8) -> Result<Self> {
        HyperLogLogPlus::new(precision, FixedRandomState::new())
            .map(Self)
            .map_err(Into::into)
            .context(InvalidInputSnafu)
    }

    /// Estimates the distinct population.
    pub fn estimate(&mut self) -> f64 {
        self.0.count()
    }
}

impl SketchState for HllState {
    type Input<'a> = HllValue<'a>;

    #[inline]
    fn update_repeated(&mut self, value: HllValue<'_>, weight: u64) -> Result<()> {
        if weight != 0 {
            match value {
                HllValue::String(value) => self.0.insert(value),
                HllValue::Encoded(bytes) => self.0.insert_any(bytes),
            }
        }
        Ok(())
    }

    #[inline]
    fn merge(&mut self, other: &Self) -> Result<()> {
        self.0
            .merge(&other.0)
            .map_err(Into::into)
            .context(InvalidInputSnafu)
    }

    fn encode(&self) -> Result<Vec<u8>> {
        bincode::serialize(&self.0).map_err(|source| Error::Encode { error: source })
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        bincode::deserialize(bytes)
            .map(Self)
            .map_err(Into::into)
            .context(InvalidInputSnafu)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shares_the_oss_string_hash_and_state_encoding() {
        for precision in [10, 14] {
            let mut original =
                HyperLogLogPlus::<String, _>::new(precision, FixedRandomState::new()).unwrap();
            let mut shared = HllState::new(precision).unwrap();
            shared
                .update_repeated(HllValue::String("ignored"), 0)
                .unwrap();
            for value in ["", "a", "a\0b", "租户"]
                .into_iter()
                .map(str::to_owned)
                .chain((0..20000).map(|i| i.to_string()))
            {
                original.insert(&value);
                shared.update_repeated(HllValue::String(&value), 9).unwrap();
            }
            assert_eq!(shared.estimate(), original.count());
            let original = bincode::serialize(&original).unwrap();
            assert_eq!(shared.encode().unwrap(), original);
            shared.merge(&HllState::decode(&original).unwrap()).unwrap();
            shared.estimate();
            assert_eq!(shared.encode().unwrap(), original);
        }
    }
}
