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

//! Mergeable sketch states for query and storage callers.

pub mod error;
pub mod frequencies;
pub mod hll;
pub mod kll;
mod value;

pub use error::{Error, Result};

/// A mergeable sketch over non-null inputs. Concrete states own their retained values.
pub trait SketchState: Sized {
    /// An input in the representation required by this algorithm.
    type Input<'a>;

    /// Applies a run of identical values. A zero weight leaves the state unchanged.
    fn update_repeated(&mut self, value: Self::Input<'_>, weight: u64) -> Result<()>;

    /// Merges the source by reference, leaving it available for subsequent queries.
    fn merge(&mut self, other: &Self) -> Result<()>;

    /// Encodes this state for storage or transfer.
    fn encode(&self) -> Result<Vec<u8>>;

    /// Restores an encoded state of this algorithm.
    fn decode(bytes: &[u8]) -> Result<Self>;
}

#[inline]
fn check_weight(current: u64, additional: u64) -> Result<()> {
    if additional > u64::MAX - current {
        return error::WeightOverflowSnafu.fail();
    }
    Ok(())
}
