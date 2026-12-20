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

//! Frontend implementation of [`QueryOptionValueProvider`].

use std::sync::Weak;

use catalog::error::InternalSnafu;
use catalog::information_schema::QueryOptionValueProvider;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use query::QueryEngine;
use session::context::QueryContextRef;
use snafu::ResultExt;

/// Resolves `query.*` options through the query engine's own `SHOW` path.
///
/// Holds the engine weakly: the catalog manager owns this provider and the
/// engine owns the catalog manager.
pub(crate) struct QueryOptionValueProviderImpl(pub(crate) Weak<dyn QueryEngine>);

impl QueryOptionValueProvider for QueryOptionValueProviderImpl {
    fn effective_value(
        &self,
        name: &str,
        query_ctx: QueryContextRef,
    ) -> catalog::error::Result<Option<String>> {
        let engine = self
            .0
            .upgrade()
            .ok_or_else(|| {
                BoxedError::new(PlainError::new(
                    "Query engine is no longer available".to_string(),
                    StatusCode::Internal,
                ))
            })
            .context(InternalSnafu)?;
        query::sql::effective_query_option_value(name, query_ctx, engine.as_ref())
            .map_err(BoxedError::new)
            .context(InternalSnafu)
    }
}
