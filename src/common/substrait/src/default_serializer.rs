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

use std::sync::{Arc, LazyLock};

use common_query::logical_plan::{
    MaterializedInput, MergeScanLogicalPlan, RegionSeqs, ScanSequenceBinding,
};
use datafusion::arrow::datatypes::Schema;
use datafusion_common::{DFSchema, DataFusionError, Result};
use datafusion_expr::logical_plan::{
    EmptyRelation, LogicalTableSource, TableScanBuilder, UNNAMED_TABLE,
};
use datafusion_expr::{LogicalPlan, UserDefinedLogicalNode};
use greptime_proto::substrait_extension::MergeScan as PbMergeScan;
use prost::Message;

use crate::extension_serializer::ExtensionSerializer;
use crate::{LogicalPlanEncoder, SerializerRegistry};

/// Substrait extension payload of one [`ScanSequenceBinding`].
///
/// The payload holds the node's own state only: the wrapped plan travels as the
/// input of the `ExtensionSingleRel` that carries this node, and the Substrait
/// consumer re-attaches the decoded child with `with_exprs_and_inputs`.
#[derive(Clone, PartialEq, prost::Message)]
struct PbScanSequenceBinding {
    /// Id of the scan position, see [`ScanSequenceBinding::scan_id`].
    #[prost(uint32, tag = "1")]
    scan_id: u32,
    /// Per-region sequence lower bounds, ordered by region id.
    #[prost(message, repeated, tag = "2")]
    after_seqs: Vec<PbRegionSeq>,
    #[prost(message, repeated, tag = "3")]
    upper_seqs: Vec<PbRegionSeq>,
}

/// Per-region sequence bound of one [`ScanSequenceBinding`].
#[derive(Clone, PartialEq, prost::Message)]
struct PbRegionSeq {
    /// Region the bound belongs to.
    #[prost(uint64, tag = "1")]
    region_id: u64,
    /// Sequence the scan of that region must read after.
    #[prost(uint64, tag = "2")]
    seq: u64,
}

/// Encodes distributed plan nodes and delegates other extensions to [`ExtensionSerializer`].
#[derive(Debug)]
pub struct DefaultSerializer;

impl DefaultSerializer {
    /// Returns the shared encoder for distributed plans.
    pub fn encoder() -> &'static LogicalPlanEncoder {
        static ENCODER: LazyLock<LogicalPlanEncoder> =
            LazyLock::new(|| LogicalPlanEncoder::new(DefaultSerializer));
        &ENCODER
    }
}

impl SerializerRegistry for DefaultSerializer {
    fn serialize_logical_plan(&self, node: &dyn UserDefinedLogicalNode) -> Result<Vec<u8>> {
        if node.name() == MaterializedInput::NAME {
            let node = node
                .as_any()
                .downcast_ref::<MaterializedInput>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast MaterializedInput".to_string())
                })?;
            node.encode_batches()
        } else if node.name() == MergeScanLogicalPlan::name() {
            let merge_scan = node
                .as_any()
                .downcast_ref::<MergeScanLogicalPlan>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast MergeScanLogicalPlan".to_string())
                })?;

            let input = merge_scan.input();
            let is_placeholder = merge_scan.is_placeholder();
            let input = Self::encoder()
                .encode(input)
                .map_err(|e| DataFusionError::External(Box::new(e)))?
                .to_vec();

            Ok(PbMergeScan {
                is_placeholder,
                input,
            }
            .encode_to_vec())
        } else if node.as_any().is::<ScanSequenceBinding>() {
            Self::serialize_scan_sequence_binding(node)
        } else {
            ExtensionSerializer.serialize_logical_plan(node)
        }
    }

    fn deserialize_logical_plan(
        &self,
        name: &str,
        bytes: &[u8],
    ) -> Result<Arc<dyn UserDefinedLogicalNode>> {
        if name == MergeScanLogicalPlan::name() {
            // This registry has no session state; the query engine decodes `MergeScan` payloads.
            Err(DataFusionError::Substrait(format!(
                "Unsupported plan node: {name}"
            )))
        } else if name == ScanSequenceBinding::name() || name == ScanSequenceBinding::RANGE_NAME {
            Self::deserialize_scan_sequence_binding(name, bytes)
        } else {
            ExtensionSerializer.deserialize_logical_plan(name, bytes)
        }
    }
}

impl DefaultSerializer {
    /// Encodes the node-local payload of a [`ScanSequenceBinding`].
    ///
    /// The wrapped plan is left out on purpose: the Substrait producer encodes
    /// it as the input of the `ExtensionSingleRel` that carries this node, so
    /// this payload is exactly the part the node itself owns.
    fn serialize_scan_sequence_binding(node: &dyn UserDefinedLogicalNode) -> Result<Vec<u8>> {
        let binding = node
            .as_any()
            .downcast_ref::<ScanSequenceBinding>()
            .ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast ScanSequenceBinding".to_string())
            })?;

        Ok(PbScanSequenceBinding {
            scan_id: binding.scan_id(),
            upper_seqs: binding
                .upper_seqs()
                .into_iter()
                .flatten()
                .map(|(&region_id, &seq)| PbRegionSeq { region_id, seq })
                .collect(),
            after_seqs: binding
                .after_seqs()
                .iter()
                .map(|(&region_id, &seq)| PbRegionSeq { region_id, seq })
                .collect(),
        }
        .encode_to_vec())
    }

    /// Rebuilds a [`ScanSequenceBinding`] from its node-local payload.
    ///
    /// The node comes back on a placeholder input and without its output schema:
    /// the Substrait consumer of the surrounding `ExtensionSingleRel` re-attaches
    /// the decoded child with `with_exprs_and_inputs`, which also restores the
    /// schema, because a binding's schema is its child's schema. This is the
    /// mechanism every single-input [`UserDefinedLogicalNode`] relies on; it does
    /// not work for [`MergeScanLogicalPlan`], whose `inputs()` returns nothing.
    ///
    /// Both extension names are accepted: the legacy [`ScanSequenceBinding::name`]
    /// must not carry upper bounds, while [`ScanSequenceBinding::RANGE_NAME`]
    /// carries the per-region upper bounds of the binding.
    fn deserialize_scan_sequence_binding(
        name: &str,
        bytes: &[u8],
    ) -> Result<Arc<dyn UserDefinedLogicalNode>> {
        let pb = PbScanSequenceBinding::decode(bytes).map_err(|e| {
            DataFusionError::Substrait(format!(
                "Failed to decode {}: {e}",
                ScanSequenceBinding::name()
            ))
        })?;
        let upper_seqs = if name == ScanSequenceBinding::RANGE_NAME {
            Some(
                pb.upper_seqs
                    .into_iter()
                    .map(|entry| (entry.region_id, entry.seq))
                    .collect(),
            )
        } else {
            if !pb.upper_seqs.is_empty() {
                return Err(DataFusionError::Substrait(
                    "Unexpected upper bounds on legacy binding".into(),
                ));
            }
            None
        };
        let after_seqs = pb
            .after_seqs
            .into_iter()
            .map(|PbRegionSeq { region_id, seq }| (region_id, seq))
            .collect::<RegionSeqs>();

        // A binding only wraps a `TableScan`, so the placeholder node is built
        // over an empty placeholder scan and then handed the placeholder input
        // the consumer replaces with the decoded child.
        let placeholder_scan = TableScanBuilder::new(
            UNNAMED_TABLE,
            Arc::new(LogicalTableSource::new(Arc::new(Schema::empty()))),
        )
        .build()?;
        let placeholder_input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        });

        let mut binding = ScanSequenceBinding::new(pb.scan_id, after_seqs, placeholder_scan);
        if let Some(upper) = upper_seqs {
            binding = binding.with_upper_seqs(upper);
        }
        binding.with_exprs_and_inputs(vec![], vec![placeholder_input])
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::{self, Formatter};

    use datafusion_common::DFSchemaRef;
    use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};

    use super::*;

    #[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd)]
    struct NameCollision(&'static str);

    impl UserDefinedLogicalNodeCore for NameCollision {
        fn name(&self) -> &str {
            self.0
        }

        fn inputs(&self) -> Vec<&LogicalPlan> {
            vec![]
        }

        fn schema(&self) -> &DFSchemaRef {
            unreachable!("serialization does not need the schema")
        }

        fn expressions(&self) -> Vec<Expr> {
            vec![]
        }

        fn fmt_for_explain(&self, f: &mut Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }

        fn with_exprs_and_inputs(&self, _: Vec<Expr>, _: Vec<LogicalPlan>) -> Result<Self> {
            Ok(self.clone())
        }
    }

    #[test]
    fn test_reject_extension_name_collisions() {
        for name in [MaterializedInput::NAME, MergeScanLogicalPlan::name()] {
            let err = DefaultSerializer
                .serialize_logical_plan(&NameCollision(name))
                .unwrap_err();
            assert!(matches!(err, DataFusionError::Internal(_)), "{name}: {err}");
        }
    }
}
