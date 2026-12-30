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

use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Buf, Bytes, BytesMut};
use common_function::aggrs::aggr_wrapper::fix_order::{
    FixStateUdafOrderingAnalyzer, UnFixStateUdafOrderingAnalyzer,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::SessionState;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionConfig;
use datafusion_expr::LogicalPlan;
use datafusion_substrait::logical_plan::consumer::{
    SubstraitConsumer, from_substrait_plan, from_substrait_plan_with_consumer,
};
use datafusion_substrait::logical_plan::producer::to_substrait_plan;
use datafusion_substrait::substrait::proto::Plan;
use prost::Message;
use snafu::ResultExt;

use crate::error::{DecodeDfPlanSnafu, DecodeRelSnafu, EncodeDfPlanSnafu, EncodeRelSnafu, Error};
use crate::{SerializerRegistry, SubstraitPlan};

pub struct DFLogicalSubstraitConvertor;

#[async_trait]
impl SubstraitPlan for DFLogicalSubstraitConvertor {
    type Error = Error;

    type Plan = LogicalPlan;

    async fn decode<B: Buf + Send>(
        &self,
        message: B,
        state: SessionState,
    ) -> Result<Self::Plan, Self::Error> {
        let plan = Plan::decode(message).context(DecodeRelSnafu)?;
        let df_plan = from_substrait_plan(&state, &plan)
            .await
            .context(DecodeDfPlanSnafu)?;
        let df_plan = FixStateUdafOrderingAnalyzer {}
            .analyze(df_plan, state.config_options())
            .context(DecodeDfPlanSnafu)?;
        Ok(df_plan)
    }

    fn encode(
        &self,
        plan: &Self::Plan,
        serializer: impl SerializerRegistry + 'static,
    ) -> Result<Bytes, Self::Error> {
        LogicalPlanEncoder::new(serializer).encode(plan)
    }
}

impl DFLogicalSubstraitConvertor {
    /// Decode with a custom consumer, retaining Greptime's state-aggregate ordering correction.
    pub async fn decode_with_consumer(
        &self,
        plan: &Plan,
        state: &SessionState,
        consumer: &impl SubstraitConsumer,
    ) -> Result<LogicalPlan, Error> {
        let df_plan = from_substrait_plan_with_consumer(consumer, plan)
            .await
            .context(DecodeDfPlanSnafu)?;
        FixStateUdafOrderingAnalyzer {}
            .analyze(df_plan, state.config_options())
            .context(DecodeDfPlanSnafu)
    }

    pub fn to_sub_plan(
        &self,
        plan: &LogicalPlan,
        serializer: impl SerializerRegistry + 'static,
    ) -> Result<Box<Plan>, Error> {
        LogicalPlanEncoder::new(serializer).produce(plan)
    }
}

/// Reuses the immutable DataFusion state for producers using the same serializer registry.
/// A producer still owns its extension declarations for each plan.
pub struct LogicalPlanEncoder {
    state: SessionState,
}

impl LogicalPlanEncoder {
    /// Builds the default encoding state with the supplied extension serializer.
    pub fn new(serializer: impl SerializerRegistry + 'static) -> Self {
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::new())
            .with_runtime_env(Arc::new(RuntimeEnv::default()))
            .with_default_features()
            .with_serializer_registry(Arc::new(serializer))
            .build();
        Self { state }
    }

    /// Encodes a logical plan with the ordering expected by the Substrait consumer.
    pub fn encode(&self, plan: &LogicalPlan) -> Result<Bytes, Error> {
        let plan = self.prepare(plan)?;
        let mut buf = BytesMut::new();
        plan.encode(&mut buf).context(EncodeRelSnafu)?;
        Ok(buf.freeze())
    }

    /// Verifies that the state-aggregate analyzer and producer can encode this plan.
    pub fn check_encodable(&self, plan: &LogicalPlan) -> Result<(), Error> {
        self.prepare(plan).map(|_| ())
    }

    fn prepare(&self, plan: &LogicalPlan) -> Result<Box<Plan>, Error> {
        let plan = UnFixStateUdafOrderingAnalyzer {}
            .analyze(plan.clone(), &Default::default())
            .context(EncodeDfPlanSnafu)?;
        self.produce(&plan)
    }

    fn produce(&self, plan: &LogicalPlan) -> Result<Box<Plan>, Error> {
        to_substrait_plan(plan, &self.state).context(EncodeDfPlanSnafu)
    }
}
