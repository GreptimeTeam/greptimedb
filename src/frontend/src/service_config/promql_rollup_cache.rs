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

use std::time::Duration;

use common_base::readable_size::ReadableSize;
use common_stat::get_total_memory_readable;
use serde::{Deserialize, Serialize};

use crate::promql_query_cache::{ConfigError, PromqlRollupCacheConfig};

/// The fraction of the host or pod memory limit the cache may hold by default.
const MEMORY_FRACTION: u64 = 128;

/// The smallest default budget, and the budget a host whose memory cannot be detected
/// gets.
const MIN_DEFAULT_BYTES: ReadableSize = ReadableSize::mb(32);

/// The largest default budget, so a host with a lot of memory does not hand one
/// process-local query cache a share of it that nothing else can use.
const MAX_DEFAULT_BYTES: ReadableSize = ReadableSize::gb(8);

/// Controls the frontend-local cache of PromQL range-query chunks.
///
/// The cache is disabled by default. When enabled, a range query whose expression is
/// in the window allowlist is cut into canonical chunks, and a chunk a request has
/// read is reused until it reaches `ttl`.
///
/// The defaults are the transitional, VM-style bounds of that opt-in cache: output
/// points within 5 minutes (`tail`) of wall-clock now bypass the cache, and a cached
/// chunk can be served for at most 30 minutes (`ttl`) from the read that produced it.
///
/// Nothing probes the source: a chunk is served without the frontend asking whether
/// the data behind it moved, and `ttl` is the whole freshness rule. The cache is
/// therefore a bounded-staleness one — a write reaches a served chunk within `ttl`,
/// and a late write can stay invisible for that long — which is the trade it makes
/// for never reading the source on the request path. It does not detect late or
/// backfill writes: no automatic late/backfill invalidation, no per-write or
/// cross-frontend broadcast, and no epoch are added, so an entry leaves by aging out
/// or through the manual reset endpoint (`POST /debug/reset_promql_rollup_cache`),
/// which is served whenever the cache is enabled, behind the same HTTP auth as the
/// other `/debug` operational routes.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct PromqlRollupCacheOptions {
    /// Whether range queries may be served from the cache.
    pub enable: bool,
    /// The total memory budget for cached chunks and their annotations.
    ///
    /// It defaults to 1/128 of the host or pod memory limit, at least 32MiB and at
    /// most 8GiB, and to 32MiB when memory detection is unavailable. An explicit size
    /// (`max_bytes = "1GiB"`) is used as it is.
    pub max_bytes: ReadableSize,
    /// The target chunk duration. It is global while the step belongs to the query,
    /// so planning aligns it down to a whole number of the query's steps, at least
    /// one: any step is cacheable, and the actual chunk stays fixed for that step.
    #[serde(with = "humantime_serde")]
    pub chunk: Duration,
    /// Output points this close to wall-clock now may still be receiving data,
    /// so they are executed directly and never cached. The default is 5 minutes:
    /// that recent window is always read from storage and never enters the cache.
    #[serde(with = "humantime_serde")]
    pub tail: Duration,
    /// How long a cached chunk is served, counted from the read that produced it.
    /// The default is 30 minutes, which bounds how long a cached chunk can be served.
    ///
    /// It is the cache's whole freshness rule: no probe decides that a chunk is still
    /// current, so this age alone bounds how stale a served answer may be. An entry
    /// reaching it is dropped, and the next request for that chunk reads storage.
    #[serde(with = "humantime_serde")]
    pub ttl: Duration,
}

impl Default for PromqlRollupCacheOptions {
    fn default() -> Self {
        Self {
            enable: false,
            max_bytes: default_max_bytes(get_total_memory_readable()),
            chunk: Duration::from_secs(300),
            tail: Duration::from_secs(300),
            ttl: Duration::from_secs(1_800),
        }
    }
}

/// The budget a host with `memory` usable bytes gets when none is configured.
fn default_max_bytes(memory: Option<ReadableSize>) -> ReadableSize {
    memory
        .map(|size| size / MEMORY_FRACTION)
        .unwrap_or_default()
        .max(MIN_DEFAULT_BYTES)
        .min(MAX_DEFAULT_BYTES)
}

impl PromqlRollupCacheOptions {
    /// Validates the options and builds the cache configuration.
    pub fn config(&self) -> Result<PromqlRollupCacheConfig, ConfigError> {
        PromqlRollupCacheConfig::new(self.max_bytes.0, self.tail, self.chunk, self.ttl)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_disabled_and_valid() {
        let options = PromqlRollupCacheOptions::default();
        assert!(!options.enable);
        assert_eq!(
            default_max_bytes(get_total_memory_readable()),
            options.max_bytes
        );
        assert_eq!(Duration::from_secs(300), options.chunk);
        assert_eq!(Duration::from_secs(300), options.tail);
        assert_eq!(Duration::from_secs(1_800), options.ttl);
        assert!(options.config().is_ok());
    }

    #[test]
    fn the_default_budget_follows_the_detected_memory() {
        for (memory, expected) in [
            // Nothing detected, and a host too small for the fraction to reach the
            // floor, both get the floor.
            (None, ReadableSize::mb(32)),
            (Some(ReadableSize(0)), ReadableSize::mb(32)),
            (Some(ReadableSize::gb(1)), ReadableSize::mb(32)),
            (Some(ReadableSize::gb(8)), ReadableSize::mb(64)),
            (Some(ReadableSize::gb(32)), ReadableSize::mb(256)),
            (Some(ReadableSize::gb(64)), ReadableSize::mb(512)),
            // The cap holds however much memory the host reports.
            (Some(ReadableSize::gb(1024)), ReadableSize::gb(8)),
        ] {
            assert_eq!(default_max_bytes(memory), expected, "memory: {memory:?}");
        }
    }

    #[test]
    fn an_explicit_budget_replaces_the_derived_one() {
        let options: PromqlRollupCacheOptions = toml::from_str("max_bytes = \"1GiB\"").unwrap();
        assert_eq!(ReadableSize::gb(1), options.max_bytes);
        assert_eq!(ReadableSize::gb(1).0, options.config().unwrap().max_bytes());

        // An unset budget is the derived one, so a configuration that only enables the
        // cache states nothing about memory and still gets a budget.
        let options: PromqlRollupCacheOptions = toml::from_str("enable = true").unwrap();
        assert_eq!(
            default_max_bytes(get_total_memory_readable()),
            options.max_bytes
        );
    }

    #[test]
    fn the_ttl_is_the_whole_freshness_bound() {
        let options = PromqlRollupCacheOptions::default();
        // Half an hour, and nothing else bounds staleness: no probe shortens it, so the
        // configured age is the age a served chunk may reach.
        assert_eq!(options.ttl, options.config().unwrap().ttl());
        assert!(
            options.ttl > options.tail,
            "a chunk has to outlive the tail it was read behind"
        );
    }

    #[test]
    fn zero_bounds_are_rejected() {
        let options = PromqlRollupCacheOptions {
            max_bytes: ReadableSize(0),
            ..Default::default()
        };
        assert_eq!(options.config(), Err(ConfigError::Bytes));

        let options = PromqlRollupCacheOptions {
            chunk: Duration::ZERO,
            ..Default::default()
        };
        assert_eq!(options.config(), Err(ConfigError::Chunk));

        let options = PromqlRollupCacheOptions {
            ttl: Duration::ZERO,
            ..Default::default()
        };
        assert_eq!(options.config(), Err(ConfigError::Ttl));
    }
}
