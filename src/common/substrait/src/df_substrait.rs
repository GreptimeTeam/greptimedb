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
use datafusion::arrow::datatypes::DataType;
use datafusion::execution::context::SessionState;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{FunctionRegistry, SessionStateBuilder};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionConfig;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{Expr, LogicalPlan, ScalarUDF, lit};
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
        LogicalPlanEncoder::new(serializer).produce(plan.clone())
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
        self.produce(plan)
    }

    fn produce(&self, plan: LogicalPlan) -> Result<Box<Plan>, Error> {
        let plan = rewrite_timezone_casts(plan, &self.state)?;
        to_substrait_plan(&plan, &self.state).context(EncodeDfPlanSnafu)
    }
}

/// Substrait has no timestamp timezone, and a zoned timestamp type decodes back to `UTC`, so a
/// cast to a non-UTC zoned timestamp would carry over its raw wall clock instead of its absolute
/// instant. Those casts are rewritten to the built-in `arrow_cast` UDF, which spells the full
/// target type out in a literal; every other expression is left untouched.
fn rewrite_timezone_casts(plan: LogicalPlan, state: &SessionState) -> Result<LogicalPlan, Error> {
    if !has_timezone_cast(&plan).context(EncodeDfPlanSnafu)? {
        return Ok(plan);
    }
    let arrow_cast = state.udf("arrow_cast").context(EncodeDfPlanSnafu)?;
    let mut rewriter = TimezoneCastRewriter { arrow_cast };
    plan.rewrite_with_subqueries(&mut rewriter)
        .map(|transformed| transformed.data)
        .context(EncodeDfPlanSnafu)
}

/// Returns the `arrow_cast` type string of a cast target that would lose its timezone in
/// Substrait, or `None` when the target needs no special encoding.
fn non_utc_timestamp_target(data_type: &DataType) -> Option<String> {
    let DataType::Timestamp(_, Some(timezone)) = data_type else {
        return None;
    };
    if timezone.eq_ignore_ascii_case("UTC") {
        return None;
    }
    let target = data_type.to_string();
    // `arrow_cast` parses this string back, so only rewrite types that round-trip.
    (target.parse::<DataType>().ok().as_ref() == Some(data_type)).then_some(target)
}

fn has_timezone_cast(plan: &LogicalPlan) -> datafusion_common::Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                let is_timezone_cast = matches!(
                    expr,
                    Expr::Cast(cast)
                        if non_utc_timestamp_target(cast.field.data_type()).is_some()
                );
                if is_timezone_cast {
                    found = true;
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            })
        })
    })?;
    Ok(found)
}

struct TimezoneCastRewriter {
    arrow_cast: Arc<ScalarUDF>,
}

impl TreeNodeRewriter for TimezoneCastRewriter {
    type Node = LogicalPlan;

    fn f_up(&mut self, node: LogicalPlan) -> datafusion_common::Result<Transformed<LogicalPlan>> {
        node.map_expressions(|expr| {
            expr.transform_up(|expr| match expr {
                Expr::Cast(cast) => match non_utc_timestamp_target(cast.field.data_type()) {
                    Some(target) => Ok(Transformed::yes(Expr::ScalarFunction(
                        ScalarFunction::new_udf(
                            Arc::clone(&self.arrow_cast),
                            vec![*cast.expr, lit(target)],
                        ),
                    ))),
                    None => Ok(Transformed::no(Expr::Cast(cast))),
                },
                expr => Ok(Transformed::no(expr)),
            })
        })
    }
}
