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

use std::sync::Arc;

use catalog::error::InternalSnafu;
use catalog::information_schema::QueryOptionValueProvider;
use common_error::ext::BoxedError;
use query::QueryEngineRef;
use session::context::QueryContextRef;
use snafu::ResultExt;

/// Resolves `query.*` options through the query engine's own `SHOW` path.
pub struct QueryOptionValueProviderImpl {
    query_engine: QueryEngineRef,
}

impl QueryOptionValueProviderImpl {
    pub fn new(query_engine: QueryEngineRef) -> Self {
        Self { query_engine }
    }
}

impl QueryOptionValueProvider for QueryOptionValueProviderImpl {
    fn effective_value(
        &self,
        name: &str,
        query_ctx: QueryContextRef,
    ) -> catalog::error::Result<Option<String>> {
        query::sql::effective_query_option_value(name, query_ctx, self.query_engine.as_ref())
            .map_err(BoxedError::new)
            .context(InternalSnafu)
    }
}

pub fn build_query_option_value_provider(
    query_engine: QueryEngineRef,
) -> Arc<dyn QueryOptionValueProvider> {
    Arc::new(QueryOptionValueProviderImpl::new(query_engine))
}
