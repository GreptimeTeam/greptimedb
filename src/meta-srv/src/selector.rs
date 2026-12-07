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

pub mod common;
pub mod lease_based;
pub mod load_based;
pub mod round_robin;
#[cfg(test)]
pub(crate) mod test_utils;
pub mod weight_compute;
pub mod weighted_choose;
use std::collections::{BTreeSet, HashMap, HashSet};

use common_meta::affinity::AffinityRequirements;
use serde::{Deserialize, Serialize};
use store_api::storage::RegionId;
use strum::AsRefStr;

use crate::error;
use crate::error::Result;

#[async_trait::async_trait]
pub trait Selector: Send + Sync {
    type Context;
    type Output;

    async fn select(&self, ctx: &Self::Context, opts: SelectorOptions<'_>) -> Result<Self::Output>;
}

/// A selector that aware of region statistics
///
/// It selects the best destination peer for a list of regions.
/// The selection is based on the region statistics, such as the region leader's write throughput.
///
/// A region is never placed on `exclude_peer_ids`, nor on its own peers in
/// `exclude_peer_ids_by_region`. It returns the regions it placed, possibly none: a region
/// without a remaining candidate is left out. Errors are for other failures.
#[async_trait::async_trait]
pub trait RegionStatAwareSelector: Send + Sync {
    type Context;
    type Output;

    async fn select(
        &self,
        ctx: &Self::Context,
        from_peer_id: u64,
        region_ids: &[RegionId],
        exclude_peer_ids: HashSet<u64>,
        exclude_peer_ids_by_region: &HashMap<RegionId, BTreeSet<u64>>,
        affinity: Option<&AffinityRequirements>,
    ) -> Result<Self::Output>;
}

pub use options::{SelectionAffinity, SelectorOptions, SelectorOptionsBuilder};

mod options {
    use std::collections::HashSet;

    use api::v1::meta::heartbeat_request::NodeWorkloads;
    use common_meta::affinity::AffinityRequirements;
    use derive_builder::Builder;

    use crate::error::{self, Result};

    /// The caller's affinity requirements for the initial selection.
    #[derive(Clone, Copy, Debug)]
    pub enum SelectionAffinity<'a> {
        Unconstrained,
        WithRequirements(&'a AffinityRequirements),
    }

    /// Options passed to a node selector.
    #[derive(Debug, Clone, Builder)]
    #[builder(
        pattern = "owned",
        custom_constructor,
        build_fn(private, name = "try_build")
    )]
    pub struct SelectorOptions<'a> {
        #[builder(private)]
        affinity: Option<&'a AffinityRequirements>,
        #[builder(default = "1")]
        min_required_items: usize,
        #[builder(default)]
        allow_duplication: bool,
        #[builder(default)]
        exclude_peer_ids: HashSet<u64>,
        #[builder(default, setter(strip_option))]
        workload_filter: Option<fn(&NodeWorkloads) -> bool>,
    }

    impl<'a> SelectorOptionsBuilder<'a> {
        /// Starts a selection with an explicit affinity choice.
        pub fn new(affinity: SelectionAffinity<'a>) -> Self {
            Self::create_empty().affinity(match affinity {
                SelectionAffinity::Unconstrained => None,
                SelectionAffinity::WithRequirements(requirements) => Some(requirements),
            })
        }

        pub fn build(self) -> Result<SelectorOptions<'a>> {
            self.try_build().map_err(|error| {
                error::UnexpectedSnafu {
                    violated: error.to_string(),
                }
                .build()
            })
        }
    }

    impl<'a> SelectorOptions<'a> {
        pub fn affinity(&self) -> Option<&'a AffinityRequirements> {
            self.affinity
        }

        pub fn min_required_items(&self) -> usize {
            self.min_required_items
        }

        pub fn allow_duplication(&self) -> bool {
            self.allow_duplication
        }

        pub fn exclude_peer_ids(&self) -> &HashSet<u64> {
            &self.exclude_peer_ids
        }

        pub fn workload_filter(&self) -> Option<fn(&NodeWorkloads) -> bool> {
            self.workload_filter
        }

        /// Preserves all placement constraints except affinity for a fallback attempt.
        pub(super) fn without_affinity(mut self) -> Self {
            self.affinity = None;
            self
        }
    }
}

/// [`SelectorType`] refers to the load balancer used when creating tables.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default, AsRefStr)]
#[serde(try_from = "String")]
pub enum SelectorType {
    /// The current load balancing is based on the number of regions on each datanode node;
    /// the more regions, the higher the load (it may be changed to Capacity Units(CU)
    /// calculation in the future).
    LoadBased,
    /// This one randomly selects from all available (in lease) nodes. Its characteristic
    /// is simplicity and fast.
    LeaseBased,
    /// This one selects the node in a round-robin way.
    /// In most cases, it's recommended and is the default option. If you're unsure which
    /// to choose, using it is usually correct.
    #[default]
    RoundRobin,
}

impl TryFrom<&str> for SelectorType {
    type Error = error::Error;

    fn try_from(value: &str) -> Result<Self> {
        match value {
            "load_based" | "LoadBased" => Ok(SelectorType::LoadBased),
            "lease_based" | "LeaseBased" => Ok(SelectorType::LeaseBased),
            "round_robin" | "RoundRobin" => Ok(SelectorType::RoundRobin),
            other => error::UnsupportedSelectorTypeSnafu {
                selector_type: other,
            }
            .fail(),
        }
    }
}

impl TryFrom<String> for SelectorType {
    type Error = error::Error;

    fn try_from(value: String) -> Result<Self> {
        SelectorType::try_from(value.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::SelectorType;
    use crate::error::Result;

    #[test]
    fn test_default_selector_type() {
        assert_eq!(SelectorType::RoundRobin, SelectorType::default());
    }

    #[test]
    fn test_convert_str_to_selector_type() {
        let lease_based = "lease_based";
        let selector_type = lease_based.try_into().unwrap();
        assert_eq!(SelectorType::LeaseBased, selector_type);
        let lease_based = "LeaseBased";
        let selector_type = lease_based.try_into().unwrap();
        assert_eq!(SelectorType::LeaseBased, selector_type);

        let load_based = "load_based";
        let selector_type = load_based.try_into().unwrap();
        assert_eq!(SelectorType::LoadBased, selector_type);
        let load_based = "LoadBased";
        let selector_type = load_based.try_into().unwrap();
        assert_eq!(SelectorType::LoadBased, selector_type);

        let unknown = "unknown";
        let selector_type: Result<SelectorType> = unknown.try_into();
        assert!(selector_type.is_err());
    }
}
