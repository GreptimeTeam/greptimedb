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

use std::fmt::{Display, Formatter};
use std::hash::{DefaultHasher, Hasher};
use std::sync::Arc;

use datafusion_common::{DataFusionError, Result};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
use prost::Message;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FilterFingerprint(u64);

impl FilterFingerprint {
    pub fn new(value: u64) -> Self {
        Self(value)
    }
}

impl Display for FilterFingerprint {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// Query-local identity for one remote dynamic filter producer.
///
/// Distinguishes independent producers(MergeScan node) that may share ordinals and child fingerprints.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RemoteDynFilterProducerId(u64);

impl RemoteDynFilterProducerId {
    pub fn new(value: u64) -> Self {
        Self(value)
    }
}

impl Display for RemoteDynFilterProducerId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FilterId {
    remote_dyn_filter_producer_id: RemoteDynFilterProducerId,
    producer_ordinal: u32,
    children_fingerprint: FilterFingerprint,
}

// NOTE(remote-dyn-filter): FilterId is source-generated and propagated; consumers should not
// recompute it from local scan state.

impl FilterId {
    pub fn new(
        remote_dyn_filter_producer_id: RemoteDynFilterProducerId,
        producer_ordinal: u32,
        children_fingerprint: FilterFingerprint,
    ) -> Self {
        Self {
            remote_dyn_filter_producer_id,
            producer_ordinal,
            children_fingerprint,
        }
    }

    pub fn producer_ordinal(&self) -> u32 {
        self.producer_ordinal
    }

    pub fn remote_dyn_filter_producer_id(&self) -> RemoteDynFilterProducerId {
        self.remote_dyn_filter_producer_id
    }
}

impl Display for FilterId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{}:{}",
            self.remote_dyn_filter_producer_id, self.producer_ordinal, self.children_fingerprint
        )
    }
}

/// Builds the query-local remote dynamic filter identity.
///
/// Identity is producer id + local ordinal + child fingerprint; routing stays outside.
pub(crate) fn build_remote_dyn_filter_id(
    remote_dyn_filter_producer_id: RemoteDynFilterProducerId,
    producer_local_ordinal: usize,
    children: &[Arc<dyn PhysicalExpr>],
) -> Result<FilterId> {
    let children_fingerprint = canonicalize_dyn_filter_children(children)?;
    let producer_local_ordinal = u32::try_from(producer_local_ordinal).map_err(|err| {
        let _ = err;
        DataFusionError::Execution("producer ordinal out of range for filter id".to_string())
    })?;
    Ok(FilterId::new(
        remote_dyn_filter_producer_id,
        producer_local_ordinal,
        children_fingerprint,
    ))
}

fn canonicalize_dyn_filter_children(
    children: &[Arc<dyn PhysicalExpr>],
) -> Result<FilterFingerprint> {
    let codec = DefaultPhysicalExtensionCodec {};
    let mut hasher = DefaultHasher::new();
    hasher.write_usize(children.len());

    for child in children {
        let proto = serialize_physical_expr(child, &codec)?;
        let mut bytes = Vec::new();
        proto
            .encode(&mut bytes)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        hasher.write_usize(bytes.len());
        hasher.write(&bytes);
    }

    Ok(FilterFingerprint::new(hasher.finish()))
}

#[cfg(test)]
mod tests {
    use datafusion_physical_expr::expressions::Column;

    use super::*;

    fn test_children(names: &[&str]) -> Vec<Arc<dyn PhysicalExpr>> {
        names
            .iter()
            .enumerate()
            .map(|(index, name)| Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>)
            .collect()
    }

    #[test]
    fn filter_id_displays_its_parts() {
        let filter_id = FilterId::new(
            RemoteDynFilterProducerId::new(42),
            3,
            FilterFingerprint::new(0xabc),
        );
        let encoded = filter_id.to_string();

        assert_eq!(encoded, "000000000000002a:3:0000000000000abc");
    }

    #[test]
    fn remote_dyn_filter_id_is_stable_for_equivalent_children() {
        let remote_dyn_filter_producer_id = RemoteDynFilterProducerId::new(42);
        let first = build_remote_dyn_filter_id(
            remote_dyn_filter_producer_id,
            3,
            &test_children(&["host", "pod"]),
        )
        .unwrap();
        let second = build_remote_dyn_filter_id(
            remote_dyn_filter_producer_id,
            3,
            &test_children(&["host", "pod"]),
        )
        .unwrap();

        assert_eq!(first, second);
    }

    #[test]
    fn remote_dyn_filter_id_changes_when_remote_dyn_filter_producer_changes() {
        let children = test_children(&["host", "pod"]);
        let baseline =
            build_remote_dyn_filter_id(RemoteDynFilterProducerId::new(42), 3, &children).unwrap();
        let different_producer_id =
            build_remote_dyn_filter_id(RemoteDynFilterProducerId::new(43), 3, &children).unwrap();

        assert_ne!(baseline, different_producer_id);
    }

    #[test]
    fn remote_dyn_filter_id_changes_when_identity_inputs_change() {
        let children = test_children(&["host", "pod"]);
        let remote_dyn_filter_producer_id = RemoteDynFilterProducerId::new(42);
        let baseline =
            build_remote_dyn_filter_id(remote_dyn_filter_producer_id, 3, &children).unwrap();
        let different_ordinal =
            build_remote_dyn_filter_id(remote_dyn_filter_producer_id, 4, &children).unwrap();
        let different_children = build_remote_dyn_filter_id(
            remote_dyn_filter_producer_id,
            3,
            &test_children(&["pod", "host"]),
        )
        .unwrap();

        assert_ne!(baseline, different_ordinal);
        assert_ne!(baseline, different_children);
    }

    #[test]
    fn remote_dyn_filter_id_supports_empty_children() {
        let remote_dyn_filter_producer_id = RemoteDynFilterProducerId::new(42);
        let first = build_remote_dyn_filter_id(remote_dyn_filter_producer_id, 1, &[]).unwrap();
        let second = build_remote_dyn_filter_id(remote_dyn_filter_producer_id, 1, &[]).unwrap();

        assert_eq!(first, second);
        assert!(first.to_string().starts_with("000000000000002a:1:"));
    }

    #[test]
    fn remote_dyn_filter_id_rejects_out_of_range_producer_ordinal() {
        let error = build_remote_dyn_filter_id(RemoteDynFilterProducerId::new(42), usize::MAX, &[])
            .unwrap_err()
            .to_string();

        assert!(error.contains("producer ordinal out of range for filter id"));
    }
}
