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

//! Invalidate local caches on all datanodes.

use arrow::datatypes::DataType as ArrowDataType;
use common_macro::admin_fn;
use common_query::error::{InvalidFuncArgsSnafu, MissingTableMutationHandlerSnafu, Result};
use datafusion_expr::{Signature, TypeSignature, Volatility};
use datatypes::prelude::*;
use session::context::QueryContextRef;
use store_api::cache_inspect::CacheTarget;

use crate::handlers::TableMutationHandlerRef;

/// Invalidates the selected caches and returns the number of responding nodes.
#[admin_fn(
    name = ClearCacheFunction,
    display_name = clear_cache,
    sig_fn = clear_signature,
    ret = uint64,
    single_row
)]
pub(crate) async fn clear_cache(
    table_mutation_handler: &TableMutationHandlerRef,
    query_ctx: &QueryContextRef,
    params: &[ValueRef<'_>],
) -> Result<Value> {
    let target = match params {
        [] => CacheTarget::All,
        [ValueRef::String(name)] => name.parse().map_err(|_| {
            InvalidFuncArgsSnafu {
                err_msg: format!("Unknown cache: {name}"),
            }
            .build()
        })?,
        _ => {
            return InvalidFuncArgsSnafu {
                err_msg: "Expected an optional cache name, disk, memory or all",
            }
            .fail();
        }
    };
    Ok(Value::from(
        table_mutation_handler
            .clear_cache(target, query_ctx.clone())
            .await? as u64,
    ))
}

fn clear_signature() -> Signature {
    Signature::one_of(
        vec![
            TypeSignature::Nullary,
            TypeSignature::Exact(vec![ArrowDataType::Utf8]),
        ],
        Volatility::Volatile,
    )
}

#[cfg(test)]
mod tests {
    use crate::function_registry::{FUNCTION_REGISTRY, get_admin_function};

    #[test]
    fn test_clear_cache_is_admin_only() {
        let name = "clear_cache";
        assert!(get_admin_function(name).is_some());
        assert!(FUNCTION_REGISTRY.get_function(name).is_none());
    }
}
