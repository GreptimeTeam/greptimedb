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

use auth::{
    PROMQL_QUERY, PermissionChecker, PermissionCheckerRef, PermissionReq, PermissionTableTarget,
    PermissionTableTargets,
};
use common_error::ext::ErrorExt;
use servers_api::error::{self as server_error, AuthSnafu};
use servers_api::prom_store::is_database_selection_label;
use servers_api::prometheus_handler::{
    MetadataPurpose, MetadataSelector, PrometheusHandler, is_promql_schema_matcher,
};
use session::context::QueryContextRef;
use snafu::ResultExt;

use crate::instance::Instance;

fn is_unqualified_database_enumeration(
    purpose: &MetadataPurpose,
    selector: &MetadataSelector,
) -> bool {
    matches!(purpose, MetadataPurpose::LabelValues(label_name) if is_database_selection_label(label_name))
        && selector.exact_metric.is_none()
        && !selector
            .matchers
            .iter()
            .any(|matcher| is_promql_schema_matcher(&matcher.name))
}

/// Authorizes metadata selectors before any catalog lookup and drops selectors
/// whose effective schema is unreadable. Explicit exact targets on an unreadable
/// schema fail with a permission error.
pub(super) async fn check_metadata_permissions(
    instance: &Instance,
    purpose: &MetadataPurpose,
    selectors: Vec<MetadataSelector>,
    ctx: &QueryContextRef,
) -> server_error::Result<Vec<MetadataSelector>> {
    PrometheusHandler::check_query_permission(instance, &[], ctx).await?;

    let mut schemas = Vec::new();
    for selector in &selectors {
        if is_unqualified_database_enumeration(purpose, selector) {
            continue;
        }
        if !schemas.contains(&selector.schema) {
            schemas.push(selector.schema.clone());
        }
    }
    let readable = filter_metadata_schema_names(instance, schemas, ctx).await?;

    let mut retained = Vec::with_capacity(selectors.len());
    for selector in selectors {
        if is_unqualified_database_enumeration(purpose, &selector)
            || readable.contains(&selector.schema)
        {
            retained.push(selector);
        } else if selector.exact_metric.is_some() {
            return auth::error::PermissionDeniedSnafu.fail().context(AuthSnafu);
        }
    }

    let mut targets = Vec::new();
    for selector in &retained {
        let Some(metric) = &selector.exact_metric else {
            continue;
        };
        let target = PermissionTableTarget::new(
            ctx.current_catalog(),
            selector.schema.as_str(),
            metric.as_str(),
        );
        if !targets.contains(&target) {
            targets.push(target);
        }
    }
    if !targets.is_empty() {
        PrometheusHandler::check_query_target_permission(
            instance,
            PermissionTableTargets::resolved(targets),
            ctx,
        )
        .await?;
    }
    Ok(retained)
}

/// Removes inaccessible metric names from metadata discovery results.
pub(crate) async fn filter_metadata_metric_names(
    instance: &Instance,
    metric_names: Vec<String>,
    schema: &str,
    query_ctx: &QueryContextRef,
) -> server_error::Result<Vec<String>> {
    let checker = instance.plugins.get::<PermissionCheckerRef>();
    if !checker.as_ref().uses_table_targets() {
        let Some(metric) = metric_names.first() else {
            return Ok(metric_names);
        };
        let target =
            PermissionTableTarget::new(query_ctx.current_catalog(), schema, metric.as_str());
        let result = checker
            .as_ref()
            .check_permission_with_table_targets(
                query_ctx.current_user(),
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![target]),
                Some(schema),
            )
            .context(AuthSnafu);
        return match result {
            Ok(_) => Ok(metric_names),
            Err(error)
                if error.status_code()
                    == common_error::status_code::StatusCode::PermissionDenied =>
            {
                Ok(Vec::new())
            }
            Err(error) => Err(error),
        };
    }

    let mut allowed = Vec::with_capacity(metric_names.len());
    for metric in metric_names {
        let target =
            PermissionTableTarget::new(query_ctx.current_catalog(), schema, metric.as_str());
        match checker
            .as_ref()
            .check_permission_with_table_targets(
                query_ctx.current_user(),
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![target]),
                Some(schema),
            )
            .context(AuthSnafu)
        {
            Ok(_) => allowed.push(metric),
            Err(error)
                if error.status_code()
                    == common_error::status_code::StatusCode::PermissionDenied => {}
            Err(error) => return Err(error),
        }
    }
    Ok(allowed)
}

/// Removes inaccessible schemas from metadata discovery results.
pub(crate) async fn filter_metadata_schema_names(
    instance: &Instance,
    schema_names: Vec<String>,
    query_ctx: &QueryContextRef,
) -> server_error::Result<Vec<String>> {
    let checker = instance.plugins.get::<PermissionCheckerRef>();
    let mut allowed = Vec::with_capacity(schema_names.len());
    for schema in schema_names {
        match checker
            .as_ref()
            .check_permission(
                query_ctx.current_user(),
                PermissionReq::SchemaRead {
                    catalog: query_ctx.current_catalog(),
                    schema: &schema,
                },
            )
            .context(AuthSnafu)
        {
            Ok(_) => allowed.push(schema),
            Err(error)
                if error.status_code()
                    == common_error::status_code::StatusCode::PermissionDenied => {}
            Err(error) => return Err(error),
        }
    }
    Ok(allowed)
}

#[cfg(test)]
mod tests {
    use promql_parser::label::{MatchOp, Matcher};

    use super::*;

    fn selector(
        schema: &str,
        matchers: Vec<Matcher>,
        exact_metric: Option<&str>,
    ) -> MetadataSelector {
        MetadataSelector {
            schema: schema.to_string(),
            name_matchers: Vec::new(),
            matchers,
            exact_metric: exact_metric.map(str::to_string),
        }
    }

    #[test]
    fn database_enumeration_qualification_uses_promql_schema_matchers() {
        let purpose = MetadataPurpose::LabelValues("x_greptime_database".to_string());
        assert!(is_unqualified_database_enumeration(
            &purpose,
            &selector("public", Vec::new(), None)
        ));
        assert!(is_unqualified_database_enumeration(
            &purpose,
            &selector(
                "public",
                vec![Matcher::new(
                    MatchOp::Equal,
                    "x_greptime_database",
                    "private"
                )],
                None
            )
        ));
        for name in ["__database__", "__schema__"] {
            assert!(
                !is_unqualified_database_enumeration(
                    &purpose,
                    &selector(
                        "private",
                        vec![Matcher::new(MatchOp::Equal, name, "private")],
                        None
                    )
                ),
                "{name}"
            );
        }
        assert!(!is_unqualified_database_enumeration(
            &purpose,
            &selector("public", Vec::new(), Some("cpu"))
        ));
        let ordinary = MetadataPurpose::LabelValues("job".to_string());
        assert!(!is_unqualified_database_enumeration(
            &ordinary,
            &selector("public", Vec::new(), None)
        ));
    }
}
