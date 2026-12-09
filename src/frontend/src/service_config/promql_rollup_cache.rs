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
/// The cache is disabled by default. When enabled, a range query whose expression is in
/// the window allowlist is cut into canonical chunks, and a chunk is reused while the
/// source table it reads has been proved by the background refresher.
///
/// The refresher probes the sequence of every source table a request asked for once per
/// `refresh_interval` and invalidates the chunks whose input the new rows reach. That
/// probe, which runs every second or so, is what keeps a served chunk fresh: a write —
/// late, backfilled, or on another frontend — reaches a served chunk within one round,
/// and `max_age` is not the freshness mechanism, only the last-resort backstop behind it.
/// The request path never probes: it reads the table's readiness, and a table no round has
/// proved yet answers from storage. The manual reset endpoint
/// (`POST /debug/reset_promql_rollup_cache`) stays available, behind the same HTTP auth as
/// the other `/debug` operational routes, as the local escape hatch it always was.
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
    /// How often the background refresher probes an active source table.
    ///
    /// It bounds how stale a served chunk can be, and it is the only thing it
    /// controls: no request waits for a round, and no request measures one.
    #[serde(with = "humantime_serde")]
    pub refresh_interval: Duration,
    /// The last-resort age backstop, not a freshness bound.
    ///
    /// Freshness is the background refresher's job: it proves a source table's sequence
    /// once per `refresh_interval` — seconds — and drops every chunk whose input the new
    /// rows reach. This bound only covers what that probe cannot describe: a truncate, a
    /// TTL or compaction removal, a DELETE mixed with a distant PUT, a physical table
    /// renamed or reused, and a refresher that stalled without failing. Nothing else would
    /// ever take such an entry out, so this is the backstop of last resort. It does not
    /// have to be long: the cache is in memory and every entry dies with the process, so
    /// an hour is enough for that role, and shortening it only adds misses.
    #[serde(with = "humantime_serde")]
    pub max_age: Duration,
}

impl Default for PromqlRollupCacheOptions {
    fn default() -> Self {
        Self {
            enable: false,
            max_bytes: default_max_bytes(get_total_memory_readable()),
            chunk: Duration::from_secs(300),
            tail: Duration::from_secs(300),
            refresh_interval: Duration::from_secs(1),
            max_age: Duration::from_secs(3_600),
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
        PromqlRollupCacheConfig::new(
            self.max_bytes.0,
            self.tail,
            self.chunk,
            self.refresh_interval,
            self.max_age,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            refresh_interval: Duration::ZERO,
            ..Default::default()
        };
        assert_eq!(options.config(), Err(ConfigError::RefreshInterval));

        let options = PromqlRollupCacheOptions {
            max_age: Duration::ZERO,
            ..Default::default()
        };
        assert_eq!(options.config(), Err(ConfigError::MaxAge));
    }

    #[test]
    fn defaults_are_disabled_and_valid() {
        let options = PromqlRollupCacheOptions::default();
        assert!(!options.enable);
        assert_eq!(Duration::from_secs(1), options.refresh_interval);
        assert!(options.config().is_ok());
    }

    #[test]
    fn the_default_max_age_is_a_last_resort_backstop() {
        let options = PromqlRollupCacheOptions::default();
        // One hour: long enough that the refresher, never this bound, decides freshness.
        assert_eq!(Duration::from_secs(3_600), options.max_age);
        assert!(
            options.max_age > options.refresh_interval * 1_000,
            "the age backstop stays orders of magnitude longer than one refresh round"
        );
    }
}
