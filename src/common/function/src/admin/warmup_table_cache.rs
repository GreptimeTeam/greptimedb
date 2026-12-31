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

//! Table cache warmup for ADMIN statements.

use arrow::datatypes::DataType as ArrowDataType;
use common_error::ext::BoxedError;
use common_macro::admin_fn;
use common_query::error::{
    InvalidFuncArgsSnafu, MissingTableMutationHandlerSnafu, Result, TableMutationSnafu,
};
use datafusion_expr::{Signature, TypeSignature, Volatility};
use datatypes::prelude::*;
use session::context::QueryContextRef;
use session::table_name::table_name_to_full_name;
use snafu::ResultExt;
use table::table_name::TableName;

use crate::admin::flush_compact_table::parse_time_range_options;
use crate::handlers::TableMutationHandlerRef;

/// Queues asynchronous table warmup and returns the number of accepted leader regions.
#[admin_fn(
    name = WarmupTableCacheFunction,
    display_name = warmup_table_cache,
    sig_fn = warmup_signature,
    ret = uint64,
    single_row
)]
pub(crate) async fn warmup_table_cache(
    table_mutation_handler: &TableMutationHandlerRef,
    query_ctx: &QueryContextRef,
    params: &[ValueRef<'_>],
) -> Result<Value> {
    let (name, range) = match params {
        [ValueRef::String(name)] => (*name, None),
        [ValueRef::String(name), ValueRef::String(options)] => (
            *name,
            parse_time_range_options(options, &query_ctx.timezone(), |_, _| Ok(false))?,
        ),
        _ => {
            return InvalidFuncArgsSnafu {
                err_msg: "Expected table name and optional start_time,end_time options",
            }
            .fail();
        }
    };
    let (catalog, schema, table) = table_name_to_full_name(name, query_ctx)
        .map_err(BoxedError::new)
        .context(TableMutationSnafu)?;
    let count = table_mutation_handler
        .warmup_table(
            TableName::new(catalog, schema, table),
            range,
            query_ctx.clone(),
        )
        .await?;
    Ok(Value::from(count as u64))
}

fn warmup_signature() -> Signature {
    Signature::one_of(
        vec![
            TypeSignature::Uniform(1, vec![ArrowDataType::Utf8]),
            TypeSignature::Uniform(2, vec![ArrowDataType::Utf8]),
        ],
        Volatility::Volatile,
    )
}

#[cfg(test)]
mod tests {
    use crate::function_registry::{FUNCTION_REGISTRY, get_admin_function};

    #[test]
    fn test_warmup_table_cache_is_admin_only() {
        let name = "warmup_table_cache";
        assert!(get_admin_function(name).is_some());
        assert!(FUNCTION_REGISTRY.get_function(name).is_none());
    }
}
