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

use std::borrow::Cow;
use std::sync::Arc;

use api::v1::greptime_request::Request;
use api::v1::{InsertRequest, InsertRequests};
use client::OutputData;
use common_query::Output;
use datafusion_expr::LogicalPlan;
use query::parser::PromQuery;
use servers::error::{self, InternalSnafu, NotSupportedSnafu, Result};
use servers::exemplar::query::Query as ExemplarQuery;
use servers::interceptor::{
    GrpcQueryInterceptor, GrpcQueryInterceptorRef, PromQueryInterceptor, PromQueryInterceptorRef,
    SqlQueryInterceptor, SqlQueryInterceptorRef,
};
use session::context::{QueryContext, QueryContextRef};
use snafu::ensure;
use table::table_reference::TableReference;

pub struct TestInterceptor;

impl SqlQueryInterceptor for TestInterceptor {
    type Error = error::Error;

    fn pre_parsing<'a>(&self, query: &'a str, _query_ctx: QueryContextRef) -> Result<Cow<'a, str>> {
        let modified_query = format!("{query};");
        Ok(Cow::Owned(modified_query))
    }
}

#[test]
fn test_sql_interceptor_wrapper() {
    let interceptor: SqlQueryInterceptorRef<error::Error> = Arc::new(TestInterceptor);
    let query = "SELECT 1";
    assert_eq!(
        "SELECT 1;",
        Some(&interceptor)
            .pre_parsing(query, QueryContext::arc())
            .unwrap()
    );
    let absent: Option<&SqlQueryInterceptorRef<error::Error>> = None;
    assert_eq!(
        "SELECT 1",
        absent.pre_parsing(query, QueryContext::arc()).unwrap()
    );
}

impl GrpcQueryInterceptor for TestInterceptor {
    type Error = error::Error;

    fn pre_execute(
        &self,
        req: &Request,
        _query_ctx: QueryContextRef,
    ) -> std::result::Result<(), Self::Error> {
        match req {
            Request::Inserts(insert) => {
                ensure!(
                    insert.inserts.iter().all(|x| x.row_count > 0),
                    NotSupportedSnafu { feat: "" }
                )
            }
            _ => {
                unreachable!()
            }
        };
        Ok(())
    }
}

#[test]
fn test_grpc_interceptor_wrapper() {
    let interceptor: GrpcQueryInterceptorRef<error::Error> = Arc::new(TestInterceptor);
    let absent: Option<&GrpcQueryInterceptorRef<error::Error>> = None;
    let rejected = Request::Inserts(InsertRequests {
        inserts: vec![InsertRequest::default()],
    });
    let accepted = Request::Inserts(InsertRequests::default());

    assert!(
        Some(&interceptor)
            .pre_execute(&rejected, QueryContext::arc())
            .is_err()
    );
    Some(&interceptor)
        .pre_execute(&accepted, QueryContext::arc())
        .unwrap();
    absent.pre_execute(&rejected, QueryContext::arc()).unwrap();
}

impl PromQueryInterceptor for TestInterceptor {
    type Error = error::Error;

    fn pre_execute(
        &self,
        query: &PromQuery,
        _expr: &promql_parser::parser::Expr,
        _plan: Option<&LogicalPlan>,
        _query_ctx: QueryContextRef,
    ) -> std::result::Result<(), Self::Error> {
        match query.query.as_str() {
            "up" => InternalSnafu { err_msg: "test" }.fail(),
            _ => Ok(()),
        }
    }

    fn post_execute(
        &self,
        output: Output,
        _query_ctx: QueryContextRef,
    ) -> std::result::Result<Output, Self::Error> {
        match output.data {
            OutputData::AffectedRows(1) => Ok(Output::new_with_affected_rows(2)),
            _ => Ok(output),
        }
    }

    fn pre_execute_exemplars(
        &self,
        query: &ExemplarQuery,
        _table: TableReference<'_>,
        _query_ctx: QueryContextRef,
    ) -> Result<()> {
        match query.expression.as_str() {
            "up" => InternalSnafu { err_msg: "test" }.fail(),
            _ => Ok(()),
        }
    }
}

#[test]
fn test_prom_interceptor_wrappers() {
    let interceptor: Option<PromQueryInterceptorRef<error::Error>> =
        Some(Arc::new(TestInterceptor));
    let absent: Option<PromQueryInterceptorRef<error::Error>> = None;
    let wrappers: [(&dyn PromQueryInterceptor<Error = error::Error>, bool); 4] = [
        (&interceptor, true),
        (&interceptor.as_ref(), true),
        (&absent, false),
        (&absent.as_ref(), false),
    ];
    let table = TableReference::bare("greptime_physical_table_metrics_exemplar");
    for (wrapper, forwards) in wrappers {
        for expression in ["up", "down"] {
            let rejected = forwards && expression == "up";
            let query = PromQuery {
                query: expression.to_string(),
                ..Default::default()
            };
            let expr = promql_parser::parser::parse(expression).unwrap();
            let exemplar_query =
                ExemplarQuery::parse(expression.into(), "0", "1", "public").unwrap();
            assert_eq!(
                wrapper
                    .pre_execute(&query, &expr, None, QueryContext::arc())
                    .is_err(),
                rejected
            );
            assert_eq!(
                wrapper
                    .pre_execute_exemplars(&exemplar_query, table, QueryContext::arc())
                    .is_err(),
                rejected
            );
        }

        let output = wrapper
            .post_execute(Output::new_with_affected_rows(1), QueryContext::arc())
            .unwrap();
        let expected_rows = if forwards { 2 } else { 1 };
        assert!(matches!(output.data, OutputData::AffectedRows(rows) if rows == expected_rows));
    }
}
