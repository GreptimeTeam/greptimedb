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

use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::expr::{AggregateFunctionParams, WindowFunctionParams};
use datafusion_expr::function::AccumulatorArgs;
use datafusion_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Expr, Signature};
use datafusion_functions_aggregate::count::Count;

/// The `count` of a `count(DISTINCT *)`. DataFusion expands the wildcard to
/// `Int64(1)`, after which it equals a user-written `count(DISTINCT 1)`, so the
/// query planner plans it with this function and later resolves it to count the
/// time index. Its column name is `count(DISTINCT *)`, so it does not collide with
/// a `count(DISTINCT 1)` in the same query.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CountDistinctWildcard {
    count: Count,
}

impl CountDistinctWildcard {
    pub fn udaf() -> Arc<AggregateUDF> {
        Arc::new(AggregateUDF::new_from_impl(Self {
            count: Count::new(),
        }))
    }

    pub fn is(func: &AggregateUDF) -> bool {
        func.inner().is::<Self>()
    }
}

#[expect(deprecated)]
fn wildcard_args() -> Vec<Expr> {
    vec![Expr::Wildcard {
        qualifier: None,
        options: Default::default(),
    }]
}

impl AggregateUDFImpl for CountDistinctWildcard {
    fn name(&self) -> &str {
        self.count.name()
    }

    fn signature(&self) -> &Signature {
        self.count.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.count.return_type(arg_types)
    }

    fn is_nullable(&self) -> bool {
        self.count.is_nullable()
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.count.default_value(data_type)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.count.accumulator(acc_args)
    }

    fn schema_name(&self, params: &AggregateFunctionParams) -> Result<String> {
        let params = AggregateFunctionParams {
            args: wildcard_args(),
            ..params.clone()
        };
        self.count.schema_name(&params)
    }

    fn human_display(&self, params: &AggregateFunctionParams) -> Result<String> {
        let params = AggregateFunctionParams {
            args: wildcard_args(),
            ..params.clone()
        };
        self.count.human_display(&params)
    }

    fn display_name(&self, params: &AggregateFunctionParams) -> Result<String> {
        let params = AggregateFunctionParams {
            args: wildcard_args(),
            ..params.clone()
        };
        self.count.display_name(&params)
    }

    fn window_function_schema_name(&self, params: &WindowFunctionParams) -> Result<String> {
        let params = WindowFunctionParams {
            args: wildcard_args(),
            ..params.clone()
        };
        self.count.window_function_schema_name(&params)
    }

    fn window_function_display_name(&self, params: &WindowFunctionParams) -> Result<String> {
        let params = WindowFunctionParams {
            args: wildcard_args(),
            ..params.clone()
        };
        self.count.window_function_display_name(&params)
    }
}
