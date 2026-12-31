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

#[cfg(feature = "ai_functions")]
pub(crate) mod ai;
pub mod anomaly;
pub(crate) mod date;
pub mod expression;
#[cfg(feature = "geo")]
pub mod geo;
pub mod json;
pub mod matches;
pub mod matches_term;
pub mod math;
pub mod primary_key;
pub(crate) mod string;
pub mod token_phrase;
pub mod vector;

pub(crate) mod avg_calc;
pub(crate) mod hll_count;
pub(crate) mod iceberg_hash;
pub mod ip;
#[cfg(test)]
pub(crate) mod test;
pub(crate) mod timestamp;
pub(crate) mod uddsketch_calc;
pub(crate) mod uddsketch_rank;
pub mod udf;
pub(crate) mod welford_stddev;

pub use iceberg_hash::{
    MAX_BUCKETS as ICEBERG_HASH_MAX_BUCKETS, equal_split_breakpoints as iceberg_hash_bounds,
};
