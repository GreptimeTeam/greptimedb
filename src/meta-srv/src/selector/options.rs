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

use std::collections::HashSet;

use api::v1::meta::heartbeat_request::NodeWorkloads;
use common_meta::affinity::AffinityRequirements;
use derive_builder::Builder;

/// The caller's affinity requirements for the initial selection.
#[derive(Clone, Copy, Debug)]
pub enum SelectionAffinity<'a> {
    /// Selects without affinity requirements.
    WithoutRequirements,
    /// Applies these requirements to the first selection attempt.
    WithRequirements(&'a AffinityRequirements),
}

impl<'a> SelectionAffinity<'a> {
    /// Converts resolved requirements into an explicit selection choice.
    pub fn from_requirements(requirements: Option<&'a AffinityRequirements>) -> Self {
        match requirements {
            Some(requirements) => Self::WithRequirements(requirements),
            None => Self::WithoutRequirements,
        }
    }
}

/// Options passed to a node selector.
#[derive(Debug, Clone, Builder)]
#[builder(pattern = "owned", custom_constructor, build_fn(skip))]
pub struct SelectorOptions<'a> {
    /// Resolved requirements used to filter candidate nodes.
    #[builder(private)]
    affinity: Option<&'a AffinityRequirements>,
    /// Minimum number of selected results. Defaults to one.
    min_required_items: usize,
    /// Whether a peer may be selected more than once. Defaults to false.
    allow_duplication: bool,
    /// Peer IDs that cannot be selected. Defaults to an empty set.
    exclude_peer_ids: HashSet<u64>,
    /// Optional filter for candidate workloads.
    #[builder(setter(strip_option))]
    workload_filter: Option<fn(&NodeWorkloads) -> bool>,
}

impl<'a> SelectorOptionsBuilder<'a> {
    /// Starts a selection with an explicit affinity choice.
    pub fn new(affinity: SelectionAffinity<'a>) -> Self {
        Self::create_empty().affinity(match affinity {
            SelectionAffinity::WithoutRequirements => None,
            SelectionAffinity::WithRequirements(requirements) => Some(requirements),
        })
    }

    /// Builds selection options with defaults for optional settings.
    pub fn build(self) -> SelectorOptions<'a> {
        SelectorOptions {
            affinity: self.affinity.flatten(),
            min_required_items: self.min_required_items.unwrap_or(1),
            allow_duplication: self.allow_duplication.unwrap_or_default(),
            exclude_peer_ids: self.exclude_peer_ids.unwrap_or_default(),
            workload_filter: self.workload_filter.flatten(),
        }
    }
}

impl<'a> SelectorOptions<'a> {
    /// Returns the requirements used to filter candidates before fallback.
    pub fn affinity(&self) -> Option<&'a AffinityRequirements> {
        self.affinity
    }

    /// Returns the minimum number of selected results.
    pub fn min_required_items(&self) -> usize {
        self.min_required_items
    }

    /// Returns whether the same peer may be selected more than once.
    pub fn allow_duplication(&self) -> bool {
        self.allow_duplication
    }

    /// Returns the IDs of peers that cannot be selected.
    pub fn exclude_peer_ids(&self) -> &HashSet<u64> {
        &self.exclude_peer_ids
    }

    /// Returns the optional filter applied to candidate workloads.
    pub fn workload_filter(&self) -> Option<fn(&NodeWorkloads) -> bool> {
        self.workload_filter
    }

    /// Preserves all placement constraints except affinity for a fallback attempt.
    pub(crate) fn without_affinity(mut self) -> Self {
        self.affinity = None;
        self
    }
}
