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

use common_query::logical_plan::{MaterializedInput, MergeScanLogicalPlan};
use datafusion_common::{DataFusionError, Result};
use datafusion_expr::UserDefinedLogicalNode;
use greptime_proto::substrait_extension::MergeScan as PbMergeScan;
use prost::Message;

use crate::extension_serializer::ExtensionSerializer;
use crate::{LogicalPlanEncoder, SerializerRegistry};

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
        } else {
            ExtensionSerializer.deserialize_logical_plan(name, bytes)
        }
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
