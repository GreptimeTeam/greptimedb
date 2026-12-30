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
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{Cast, Expr, LogicalPlan, Projection, lit};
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

/// Substrait has no timestamp timezone, and a zoned timestamp decodes back to `UTC`, so casts,
/// try casts, and literals targeting non-UTC zoned timestamps would lose the exact zone. Those
/// expressions are rewritten to the built-in `arrow_cast`/`arrow_try_cast` UDFs, which spell the
/// full target type out in a literal; every other expression is left untouched.
fn rewrite_timezone_casts(plan: LogicalPlan, state: &SessionState) -> Result<LogicalPlan, Error> {
    if !has_timezone_rewrite(&plan).context(EncodeDfPlanSnafu)? {
        return Ok(plan);
    }
    let arrow_cast = state.udf("arrow_cast").context(EncodeDfPlanSnafu)?;
    let arrow_try_cast = state.udf("arrow_try_cast").context(EncodeDfPlanSnafu)?;
    plan.transform_up_with_subqueries(|plan| {
        let rewritten = plan.map_expressions(|expr| {
            expr.transform_up(|expr| {
                if !needs_timezone_rewrite(&expr) {
                    return Ok(Transformed::no(expr));
                }
                let rewritten = match expr {
                    Expr::Cast(cast) => {
                        let target = cast.field.data_type().to_string();
                        arrow_cast.call(vec![*cast.expr, lit(target)])
                    }
                    Expr::TryCast(cast) => {
                        let target = cast.field.data_type().to_string();
                        arrow_try_cast.call(vec![*cast.expr, lit(target)])
                    }
                    Expr::Literal(value, metadata) => {
                        let target = value.data_type().to_string();
                        arrow_cast.call(vec![
                            Expr::Literal(utc_timestamp(value), metadata),
                            lit(target),
                        ])
                    }
                    other => return Ok(Transformed::no(other)),
                };
                Ok(Transformed::yes(rewritten))
            })
        })?;
        // VALUES carries both expressions and a schema. The wire schema decodes zoned
        // timestamps as UTC, so make each cell emit UTC after evaluating it in its own
        // zone. Restore the declared zone above the relation, keeping the same instant.
        let LogicalPlan::Values(mut values) = rewritten.data else {
            return Ok(rewritten);
        };
        if !has_zoned_fields(&values.schema) {
            return Ok(Transformed::new(
                LogicalPlan::Values(values),
                rewritten.transformed,
                rewritten.tnr,
            ));
        }
        let original = Arc::clone(&values.schema);
        let mut fields = Vec::new();
        let mut projection = Vec::new();
        for (i, (qualifier, field)) in original.iter().enumerate() {
            let column = Expr::Column(datafusion_common::Column::new(
                qualifier.cloned(),
                field.name(),
            ));
            let mut output = Arc::clone(field);
            if let DataType::Timestamp(unit, Some(zone)) = field.data_type()
                && is_non_utc_timezone(zone)
            {
                let utc = DataType::Timestamp(*unit, Some("UTC".into()));
                for row in &mut values.values {
                    let cell = row.get_mut(i).ok_or_else(|| {
                        datafusion_common::plan_datafusion_err!("VALUES row missing column {i}")
                    })?;
                    let expr = std::mem::replace(cell, lit(ScalarValue::Null));
                    *cell = Expr::Cast(Cast::new(Box::new(expr), utc.clone()));
                }
                output = Arc::new(field.as_ref().clone().with_data_type(utc));
                projection.push(arrow_cast.call(vec![column, lit(field.data_type().to_string())]));
            } else {
                projection.push(column);
            }
            fields.push((qualifier.cloned(), output));
        }
        values.schema = Arc::new(DFSchema::new_with_metadata(
            fields,
            original.metadata().clone(),
        )?);
        Ok(Transformed::yes(LogicalPlan::Projection(
            Projection::try_new_with_schema(
                projection,
                Arc::new(LogicalPlan::Values(values)),
                original,
            )?,
        )))
    })
    .map(|transformed| transformed.data)
    .context(EncodeDfPlanSnafu)
}

fn utc_timestamp(mut value: ScalarValue) -> ScalarValue {
    match &mut value {
        ScalarValue::TimestampSecond(_, zone)
        | ScalarValue::TimestampMillisecond(_, zone)
        | ScalarValue::TimestampMicrosecond(_, zone)
        | ScalarValue::TimestampNanosecond(_, zone) => *zone = Some("UTC".into()),
        _ => {}
    }
    value
}

fn is_non_utc_timestamp(data_type: &DataType) -> bool {
    let DataType::Timestamp(_, Some(timezone)) = data_type else {
        return false;
    };
    is_non_utc_timezone(timezone)
}

fn is_non_utc_timezone(timezone: &str) -> bool {
    timezone != "UTC"
}

fn is_non_utc_timestamp_literal(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::TimestampSecond(_, Some(timezone))
        | ScalarValue::TimestampMillisecond(_, Some(timezone))
        | ScalarValue::TimestampMicrosecond(_, Some(timezone))
        | ScalarValue::TimestampNanosecond(_, Some(timezone)) => is_non_utc_timezone(timezone),
        _ => false,
    }
}

fn needs_timezone_rewrite(expr: &Expr) -> bool {
    match expr {
        Expr::Cast(cast) => is_non_utc_timestamp(cast.field.data_type()),
        Expr::TryCast(cast) => is_non_utc_timestamp(cast.field.data_type()),
        Expr::Literal(value, _) => is_non_utc_timestamp_literal(value),
        _ => false,
    }
}

fn has_zoned_fields(schema: &DFSchema) -> bool {
    schema
        .fields()
        .iter()
        .any(|f| is_non_utc_timestamp(f.data_type()))
}

fn has_timezone_rewrite(plan: &LogicalPlan) -> datafusion_common::Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Values(values) = node
            && has_zoned_fields(&values.schema)
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                if needs_timezone_rewrite(expr) {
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
