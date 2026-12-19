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

use std::sync::{Arc, Mutex};

use axum::Router;

use crate::http::authorize::bind_v1_schema_scope;

pub(crate) fn scope_v1_routes(router: Router) -> Router {
    router.layer(axum::middleware::from_fn(bind_v1_schema_scope))
}

/// Shared registration of schema- and catalog-scoped routes.
#[derive(Default, Clone)]
pub struct RouterConfigurator {
    schema_scoped: Arc<Mutex<Router>>,
    catalog_scoped: Arc<Mutex<Router>>,
}

impl RouterConfigurator {
    /// Returns the schema routes before admission middleware is applied.
    pub fn schema_scoped_router(&self) -> Router {
        self.schema_scoped.lock().unwrap().clone()
    }

    /// Returns the routes that handle their own resource authorization.
    pub fn catalog_scoped_router(&self) -> Router {
        self.catalog_scoped.lock().unwrap().clone()
    }

    /// Preserves both scopes for standalone use. Do not pass this router to
    /// [`HttpServerBuilder::with_extra_router`](crate::http::HttpServerBuilder::with_extra_router).
    /// That would apply schema admission twice to schema routes and incorrectly
    /// apply it to catalog routes. When building an `HttpServer`, always use
    /// [`HttpServerBuilder::with_router_configurator`](crate::http::HttpServerBuilder::with_router_configurator).
    pub fn router(&self) -> Router {
        scope_v1_routes(self.schema_scoped_router()).merge(self.catalog_scoped_router())
    }

    /// Authenticated `/v1/*` routes require schema admission by default.
    /// Routes outside `/v1` are unaffected.
    pub fn configure(&self, f: impl FnOnce(Router) -> Router) {
        let mut router = self.schema_scoped.lock().unwrap();
        *router = f(router.clone());
    }

    /// These routes skip schema admission and must authorize their own resources.
    pub fn configure_catalog_scoped(&self, f: impl FnOnce(Router) -> Router) {
        let mut router = self.catalog_scoped.lock().unwrap();
        *router = f(router.clone());
    }
}
