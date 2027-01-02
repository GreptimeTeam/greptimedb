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

mod dispatcher;
pub mod error;
mod etl;
mod manager;
mod metrics;
pub mod options;
mod tablesuffix;

pub use etl::ctx_req::{ContextOpt, ContextReq};
pub use etl::processor::Processor;
pub use etl::transform::GreptimeTransformer;
pub use etl::transform::transformer::greptime::project_rows_to_populated_columns;
pub use etl::transform::transformer::greptime::{GreptimePipelineParams, SchemaInfo};
pub use etl::transform::transformer::identity_pipeline;
pub use etl::{
    Content, DispatchedTo, Pipeline, PipelineExecOutput, PipelineProcessOutput, TransformedOutput,
    TransformerMode, parse, parse_with_options,
};
pub use manager::{
    GREPTIME_INTERNAL_IDENTITY_PIPELINE_NAME, GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME,
    GREPTIME_INTERNAL_TRACE_PIPELINE_V2_NAME, IdentityTimeIndex, PipelineContext,
    PipelineDefinition, PipelineInfo, PipelineRef, PipelineTableRef, PipelineVersion, PipelineWay,
    SelectInfo, pipeline_operator, table, util,
};
pub use options::PipelineOptions;

#[macro_export]
macro_rules! unwrap_or_continue_if_err {
    ($result:expr, $condition:expr) => {{
        match $result {
            Ok(value) => value,
            Err(e) => {
                if $condition {
                    continue;
                } else {
                    return Err(e);
                }
            }
        }
    }};
}

pub fn truthy<V: AsRef<str>>(v: V) -> bool {
    let v = v.as_ref().to_lowercase();
    v == "true" || v == "1" || v == "yes" || v == "on" || v == "t"
}
