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

//! Metadata cache capacities are read at registry construction from
//! `GREPTIMEDB_<UPPERCASE_CACHE_NAME>_MAX_ENTRIES` (for example,
//! `GREPTIMEDB_TABLE_INFO_CACHE_MAX_ENTRIES`). Missing, invalid or zero
//! values keep the default of 65,536 entries per cache.
//!
//! `GREPTIMEDB_TABLE_NAME_CACHE_MAX_INFLIGHT_BATCHES` limits concurrent backend
//! reads per table name cache. It accepts integers from 1 to 65,535 and defaults
//! to 8 when unset or invalid.

pub mod error;

use std::hash::Hash;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use catalog::kvbackend::new_table_cache;
use common_meta::cache::{
    CacheRegistry, CacheRegistryBuilder, LayeredCacheRegistry, LayeredCacheRegistryBuilder,
    TableNameCacheRef, new_flow_info_cache, new_schema_cache, new_table_flownode_set_cache,
    new_table_info_cache, new_table_name_cache_with_concurrency, new_table_route_cache,
    new_table_schema_cache, new_view_info_cache,
};
use common_meta::kv_backend::KvBackendRef;
use moka::future::{Cache, CacheBuilder};
use partition::cache::new_partition_info_cache;
use snafu::OptionExt;

use crate::error::Result;

const DEFAULT_CACHE_MAX_CAPACITY: u64 = 65536;
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(10 * 60);
const DEFAULT_CACHE_TTI: Duration = Duration::from_secs(5 * 60);

pub const FLOW_INFO_CACHE_NAME: &str = "flow_info_cache";
pub const TABLE_INFO_CACHE_NAME: &str = "table_info_cache";
pub const VIEW_INFO_CACHE_NAME: &str = "view_info_cache";
pub const TABLE_NAME_CACHE_NAME: &str = "table_name_cache";
pub const TABLE_CACHE_NAME: &str = "table_cache";
pub const SCHEMA_CACHE_NAME: &str = "schema_cache";
pub const TABLE_SCHEMA_NAME_CACHE_NAME: &str = "table_schema_name_cache";
pub const TABLE_FLOWNODE_SET_CACHE_NAME: &str = "table_flownode_set_cache";
pub const TABLE_ROUTE_CACHE_NAME: &str = "table_route_cache";
pub const PARTITION_INFO_CACHE_NAME: &str = "partition_info_cache";

/// Builds the datanode cache registry with base metadata caches before derived caches.
///
/// Invalidating the base layer first prevents a concurrent query from refilling a derived cache
/// from stale metadata after that derived cache has been invalidated.
pub fn build_datanode_layered_cache_registry(kv_backend: KvBackendRef) -> LayeredCacheRegistry {
    let cache = CacheBuilder::new(cache_capacity(TABLE_SCHEMA_NAME_CACHE_NAME)).build();
    let table_id_schema_cache = Arc::new(new_table_schema_cache(
        TABLE_SCHEMA_NAME_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));

    let cache = default_cache(SCHEMA_CACHE_NAME);
    let schema_cache = Arc::new(new_schema_cache(
        SCHEMA_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));

    let cache = default_cache(TABLE_INFO_CACHE_NAME);
    let table_info_cache = Arc::new(new_table_info_cache(
        TABLE_INFO_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));

    let table_name_cache = build_table_name_cache(kv_backend.clone());

    let cache = default_cache(TABLE_ROUTE_CACHE_NAME);
    let table_route_cache = Arc::new(new_table_route_cache(
        TABLE_ROUTE_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));

    let cache = default_cache(TABLE_CACHE_NAME);
    let table_cache = Arc::new(new_table_cache(
        TABLE_CACHE_NAME.to_string(),
        cache,
        table_info_cache.clone(),
        table_name_cache.clone(),
    ));

    let cache = default_cache(PARTITION_INFO_CACHE_NAME);
    let partition_info_cache = Arc::new(new_partition_info_cache(
        PARTITION_INFO_CACHE_NAME.to_string(),
        cache,
        table_route_cache.clone(),
    ));

    let base_registry = CacheRegistryBuilder::default()
        .add_cache(table_id_schema_cache)
        .add_cache(schema_cache)
        .add_cache(table_info_cache)
        .add_cache(table_name_cache)
        .add_cache(table_route_cache)
        .build();
    let derived_registry = CacheRegistryBuilder::default()
        .add_cache(table_cache)
        .add_cache(partition_info_cache)
        .build();

    LayeredCacheRegistryBuilder::default()
        .add_cache_registry(base_registry)
        .add_cache_registry(derived_registry)
        .build()
}

/// Builds the base metadata caches for frontend, flownode and standalone.
pub fn build_fundamental_cache_registry(kv_backend: KvBackendRef) -> CacheRegistry {
    // Builds table info cache
    let cache = default_cache(TABLE_INFO_CACHE_NAME);
    let table_info_cache = Arc::new(new_table_info_cache(
        TABLE_INFO_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));

    // Builds table name cache
    let table_name_cache = build_table_name_cache(kv_backend.clone());

    // Builds table route cache
    let cache = default_cache(TABLE_ROUTE_CACHE_NAME);
    let table_route_cache = Arc::new(new_table_route_cache(
        TABLE_ROUTE_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));

    // Builds table flownode set cache
    let cache = default_cache(TABLE_FLOWNODE_SET_CACHE_NAME);
    let table_flownode_set_cache = Arc::new(new_table_flownode_set_cache(
        TABLE_FLOWNODE_SET_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));
    let flow_info_cache = Arc::new(new_flow_info_cache(
        FLOW_INFO_CACHE_NAME.to_string(),
        default_cache(FLOW_INFO_CACHE_NAME),
        kv_backend.clone(),
    ));
    // Builds the view info cache
    let cache = default_cache(VIEW_INFO_CACHE_NAME);
    let view_info_cache = Arc::new(new_view_info_cache(
        VIEW_INFO_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));

    // Builds schema cache
    let cache = default_cache(SCHEMA_CACHE_NAME);
    let schema_cache = Arc::new(new_schema_cache(
        SCHEMA_CACHE_NAME.to_string(),
        cache,
        kv_backend.clone(),
    ));

    let table_id_schema_cache = Arc::new(new_table_schema_cache(
        TABLE_SCHEMA_NAME_CACHE_NAME.to_string(),
        CacheBuilder::new(cache_capacity(TABLE_SCHEMA_NAME_CACHE_NAME)).build(),
        kv_backend,
    ));
    CacheRegistryBuilder::default()
        .add_cache(table_info_cache)
        .add_cache(table_name_cache)
        .add_cache(table_route_cache)
        .add_cache(view_info_cache)
        .add_cache(flow_info_cache)
        .add_cache(table_flownode_set_cache)
        .add_cache(schema_cache)
        .add_cache(table_id_schema_cache)
        .build()
}

/// Adds the table and partition caches after the base caches they depend on.
pub fn with_default_composite_cache_registry(
    builder: LayeredCacheRegistryBuilder,
) -> Result<LayeredCacheRegistryBuilder> {
    let table_info_cache = builder.get().context(error::CacheRequiredSnafu {
        name: TABLE_INFO_CACHE_NAME,
    })?;
    let table_name_cache = builder.get().context(error::CacheRequiredSnafu {
        name: TABLE_NAME_CACHE_NAME,
    })?;
    let table_route_cache = builder.get().context(error::CacheRequiredSnafu {
        name: TABLE_ROUTE_CACHE_NAME,
    })?;

    // Builds table cache
    let cache = default_cache(TABLE_CACHE_NAME);
    let table_cache = Arc::new(new_table_cache(
        TABLE_CACHE_NAME.to_string(),
        cache,
        table_info_cache,
        table_name_cache,
    ));

    let cache = default_cache(PARTITION_INFO_CACHE_NAME);
    let partition_info_cache = Arc::new(new_partition_info_cache(
        PARTITION_INFO_CACHE_NAME.to_string(),
        cache,
        table_route_cache,
    ));

    let registry = CacheRegistryBuilder::default()
        .add_cache(table_cache)
        .add_cache(partition_info_cache)
        .build();

    Ok(builder.add_cache_registry(registry))
}

fn build_table_name_cache(kv_backend: KvBackendRef) -> TableNameCacheRef {
    let concurrency = std::env::var("GREPTIMEDB_TABLE_NAME_CACHE_MAX_INFLIGHT_BATCHES").ok();
    Arc::new(new_table_name_cache_with_concurrency(
        TABLE_NAME_CACHE_NAME.to_string(),
        default_cache(TABLE_NAME_CACHE_NAME),
        kv_backend,
        parse_max_inflight_batches(concurrency.as_deref()),
    ))
}

fn parse_max_inflight_batches(value: Option<&str>) -> Option<NonZeroU16> {
    value.and_then(|value| value.parse().ok())
}

fn default_cache<K: Send + Sync + Hash + Eq + 'static, V: Send + Sync + Clone + 'static>(
    name: &str,
) -> Cache<K, V> {
    CacheBuilder::new(cache_capacity(name))
        .time_to_live(DEFAULT_CACHE_TTL)
        .time_to_idle(DEFAULT_CACHE_TTI)
        .build()
}

fn cache_capacity(name: &str) -> u64 {
    let key = format!("GREPTIMEDB_{}_MAX_ENTRIES", name.to_ascii_uppercase());
    parse_cache_capacity(std::env::var(key).ok().as_deref())
}

fn parse_cache_capacity(value: Option<&str>) -> u64 {
    value
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|capacity| *capacity > 0)
        .unwrap_or(DEFAULT_CACHE_MAX_CAPACITY)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_max_inflight_batches() {
        for value in [None, Some(""), Some("0"), Some("invalid"), Some("65536")] {
            assert_eq!(parse_max_inflight_batches(value), None);
        }
        assert_eq!(parse_max_inflight_batches(Some("1")), Some(NonZeroU16::MIN));
        assert_eq!(parse_max_inflight_batches(Some("16")), NonZeroU16::new(16));
    }

    #[test]
    fn test_parse_cache_capacity() {
        for value in [
            None,
            Some(""),
            Some("0"),
            Some("-1"),
            Some("1MiB"),
            Some("18446744073709551616"),
        ] {
            assert_eq!(parse_cache_capacity(value), DEFAULT_CACHE_MAX_CAPACITY);
        }
        assert_eq!(parse_cache_capacity(Some("1")), 1);
        assert_eq!(parse_cache_capacity(Some("262144")), 262144);
    }

    #[test]
    fn test_default_cache_expiry() {
        let policy = default_cache::<u64, u64>(TABLE_INFO_CACHE_NAME).policy();
        assert_eq!(policy.time_to_live(), Some(DEFAULT_CACHE_TTL));
        assert_eq!(policy.time_to_idle(), Some(DEFAULT_CACHE_TTI));
    }
}
