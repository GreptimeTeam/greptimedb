// Copyright 2023-2026 GrepTime Inc.
//
// This file is part of the GreptimeDB Enterprise Edition and is licensed under
// the GreptimeDB Enterprise License. You may not use this file except in
// compliance with that license. A copy of the license is available at the root
// of this repository in the file LICENSE-ENTERPRISE.
//
// Unless required by applicable law or agreed to in writing, this software is
// distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied.

//! `ADMIN flow_audit(...)`, `ADMIN flow_backfill(...)` and
//! `ADMIN flow_backfill_status(...)`.
//!
//! Like every `ADMIN` function they run only from a session whose current
//! catalog is `greptime`; a flow in another catalog is addressed with an
//! explicit `<catalog>.<flow>` from such a session. A session in another
//! catalog is refused before the flow name is parsed.
//!
//! All three are routed operator tools shaped exactly like `ADMIN flush_flow`:
//! they resolve `[<catalog>.]<flow>` and ask the flow service handler, which
//! forwards one flow-admin call to the flownode that owns the flow. Nothing is
//! decided here beyond parsing the arguments: the function is named in the call
//! and its answer comes back through the response extension. The audit's arguments
//! travel as [`AdminArg`]s, so a SQL `NULL` stays a `NULL` at its own position
//! instead of becoming a string; the backfill entry points carry no `NULL` and keep
//! the plain string form.

use arrow::datatypes::DataType as ArrowDataType;
use chrono::DateTime;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_macro::admin_fn;
use common_query::error::{
    ExecuteSnafu, InvalidFuncArgsSnafu, MissingFlowServiceHandlerSnafu, Result,
    UnsupportedInputDataTypeSnafu,
};
use datafusion_expr::{Signature, TypeSignature, Volatility};
use datatypes::value::{Value, ValueRef};
use session::context::QueryContextRef;
use snafu::{ResultExt, ensure};
use sql::ast::ObjectNamePartExt;
use sql::parser::ParserContext;

use crate::flow_admin_args::{AdminArg, AdminArgs};
use crate::handlers::FlowServiceHandlerRef;

/// Extension key every flow-admin call answers with, whichever function ran.
pub(crate) const FLOW_ADMIN_RESULT_KEY: &str = "flow_admin_result";

/// The flow-admin function `ADMIN flow_audit` runs on the owning flownode.
const FLOW_AUDIT: &str = "flow_audit";
/// The flow-admin function `ADMIN flow_backfill` runs on the owning flownode.
const FLOW_BACKFILL: &str = "flow_backfill";
/// The flow-admin function `ADMIN flow_backfill_status` runs.
const FLOW_BACKFILL_STATUS: &str = "flow_backfill_status";

/// `ADMIN flow_backfill(<flow>, <startMillis>, <endMillis>)`.
///
/// Returns the attempt id, which is meaningful only to the process that
/// answered and survives no restart.
///
/// The two endpoints are literals of exactly two forms, and may differ from
/// each other: a signed Int64 of epoch milliseconds of source event time, or a
/// single-quoted RFC 3339 timestamp with an explicit offset
/// (`'2025-01-01T00:00:00Z'`, `'2025-01-01 08:00:00+08:00'`). A timestamp is
/// converted to exact epoch milliseconds: a value finer than one millisecond
/// is refused instead of being truncated, because rounding would move a range
/// boundary.
#[admin_fn(
    name = FlowBackfillFunction,
    display_name = flow_backfill,
    sig_fn = flow_backfill_signature,
    ret = string,
    preserve_error
)]
pub(crate) async fn flow_backfill(
    flow_service_handler: &FlowServiceHandlerRef,
    query_ctx: &QueryContextRef,
    params: &[ValueRef<'_>],
) -> Result<Value> {
    ensure!(
        params.len() == 3,
        InvalidFuncArgsSnafu {
            err_msg: format!(
                "flow_backfill expects 3 arguments (<flow>, <startMillis>, <endMillis>), received {}",
                params.len()
            ),
        }
    );
    let (catalog_name, flow_name) = parse_flow_name(&params[0], query_ctx, "flow_backfill")?;
    let start_ms = parse_millis(&params[1], "startMillis")?;
    let end_ms = parse_millis(&params[2], "endMillis")?;

    // The range travels as its own normalized arguments; the flow the call is
    // about is already carried by the route. Both endpoints are decimal
    // milliseconds, so the plain string form says everything there is to say.
    let res = flow_service_handler
        .admin(
            &catalog_name,
            &flow_name,
            FLOW_BACKFILL,
            AdminArgs::Legacy(vec![start_ms.to_string(), end_ms.to_string()]),
            query_ctx.clone(),
        )
        .await?;

    Ok(Value::from(
        response_extension(&res, FLOW_ADMIN_RESULT_KEY)?.as_str(),
    ))
}

/// `ADMIN flow_audit(<flow>, <startMillis>, <endMillis>[, <sampleSeries>[, <maxAttempts>]])`.
///
/// Returns the auditor's report as one JSON string. The fourth argument is the
/// number of source series to compare, and `NULL` is the explicit whole-range
/// request; an omitted fourth argument asks for the flownode's own default sample,
/// which is not the same thing and is therefore never filled in here. The fifth
/// argument bounds how many observations a pending flow may take.
#[admin_fn(
    name = FlowAuditFunction,
    display_name = flow_audit,
    sig_fn = flow_audit_signature,
    ret = string
)]
pub(crate) async fn flow_audit(
    flow_service_handler: &FlowServiceHandlerRef,
    query_ctx: &QueryContextRef,
    params: &[ValueRef<'_>],
) -> Result<Value> {
    ensure!(
        (3..=5).contains(&params.len()),
        InvalidFuncArgsSnafu {
            err_msg: format!(
                "flow_audit expects 3 to 5 arguments (<flow>, <startMillis>, <endMillis>[, \
                 <sampleSeries>[, <maxAttempts>]]), received {}",
                params.len()
            ),
        }
    );
    let (catalog_name, flow_name) = parse_flow_name(&params[0], query_ctx, "flow_audit")?;
    let start_ms = parse_millis(&params[1], "startMillis")?;
    let end_ms = parse_millis(&params[2], "endMillis")?;
    // Every further argument keeps its own position: an omitted one stays omitted so
    // the flownode applies its own default, and `NULL` travels as `NULL`.
    let mut args = vec![
        AdminArg::value(start_ms.to_string()),
        AdminArg::value(end_ms.to_string()),
    ];
    if let Some(sample) = params.get(3) {
        args.push(parse_count_arg(sample, "sampleSeries")?);
    }
    if let Some(attempts) = params.get(4) {
        args.push(parse_count_arg(attempts, "maxAttempts")?);
    }

    let res = flow_service_handler
        .admin(
            &catalog_name,
            &flow_name,
            FLOW_AUDIT,
            AdminArgs::Typed(args),
            query_ctx.clone(),
        )
        .await?;

    Ok(Value::from(
        response_extension(&res, FLOW_ADMIN_RESULT_KEY)?.as_str(),
    ))
}

/// One optional count argument of `flow_audit`: a positive integer or `NULL`.
///
/// The bound and the meaning of each count belong to the flownode that runs the audit,
/// so this only refuses what is not a count at all; a `NULL` is a request, not a
/// missing value.
fn parse_count_arg(param: &ValueRef<'_>, name: &str) -> Result<AdminArg> {
    match param {
        ValueRef::Null => Ok(AdminArg::Null),
        ValueRef::Int64(count) if *count > 0 => Ok(AdminArg::value(count.to_string())),
        ValueRef::UInt64(count) if *count > 0 => Ok(AdminArg::value(count.to_string())),
        other => InvalidFuncArgsSnafu {
            err_msg: format!(
                "{name} must be a positive integer literal or NULL, actual type: {:?}",
                other.data_type()
            ),
        }
        .fail(),
    }
}

/// `ADMIN flow_backfill_status(<flow>)`.
///
/// Returns the JSON status of the attempt the answering process currently
/// knows about; `null` when it knows none.
#[admin_fn(
    name = FlowBackfillStatusFunction,
    display_name = flow_backfill_status,
    sig_fn = flow_backfill_status_signature,
    ret = string,
    preserve_error
)]
pub(crate) async fn flow_backfill_status(
    flow_service_handler: &FlowServiceHandlerRef,
    query_ctx: &QueryContextRef,
    params: &[ValueRef<'_>],
) -> Result<Value> {
    ensure!(
        params.len() == 1,
        InvalidFuncArgsSnafu {
            err_msg: format!(
                "flow_backfill_status expects 1 argument (<flow>), received {}",
                params.len()
            ),
        }
    );
    let (catalog_name, flow_name) = parse_flow_name(&params[0], query_ctx, "flow_backfill_status")?;

    let res = flow_service_handler
        .admin(
            &catalog_name,
            &flow_name,
            FLOW_BACKFILL_STATUS,
            AdminArgs::Legacy(vec![]),
            query_ctx.clone(),
        )
        .await?;

    Ok(Value::from(
        response_extension(&res, FLOW_ADMIN_RESULT_KEY)?.as_str(),
    ))
}

/// Parses `<flow>` or `<catalog>.<flow>`, defaulting to the current catalog.
fn parse_flow_name(
    param: &ValueRef<'_>,
    query_ctx: &QueryContextRef,
    function: &'static str,
) -> Result<(String, String)> {
    let ValueRef::String(flow_name) = param else {
        return UnsupportedInputDataTypeSnafu {
            function,
            datatypes: vec![param.data_type()],
        }
        .fail();
    };
    parse_flow_name_arg(flow_name, query_ctx)
}

/// Resolves the flow a `flow_backfill`/`flow_backfill_status` argument names.
///
/// The target is always parsed with the connection's own dialect, exactly as the
/// entry points have always read it. The parser reads the fully double-quoted
/// `<catalog>.<flow>` target an audit's advisory `ADMIN flow_backfill` command emits
/// as two identifiers under every supported dialect, so those commands resolve to
/// exactly the pair the audit resolved. A target the dialect parses only as a prefix
/// of the given text is refused instead of being resolved with the rest silently
/// dropped.
pub fn parse_flow_name_arg(
    flow_name: &str,
    query_ctx: &QueryContextRef,
) -> Result<(String, String)> {
    let obj_name = ParserContext::parse_table_name_fully(flow_name, query_ctx.sql_dialect())
        .map_err(BoxedError::new)
        .context(ExecuteSnafu)?;

    match &obj_name.0[..] {
        [flow_name] => Ok((
            query_ctx.current_catalog().to_string(),
            flow_name.to_string_unquoted(),
        )),
        [catalog, flow_name] => Ok((catalog.to_string_unquoted(), flow_name.to_string_unquoted())),
        _ => InvalidFuncArgsSnafu {
            err_msg: format!(
                "expect flow name to be <catalog>.<flow-name> or <flow-name>, actual: {}",
                obj_name
            ),
        }
        .fail(),
    }
}

/// Parses one range endpoint: epoch milliseconds as an Int64, or an RFC 3339
/// timestamp string with an explicit offset.
fn parse_millis(param: &ValueRef<'_>, name: &str) -> Result<i64> {
    match param {
        ValueRef::Int64(millis) => Ok(*millis),
        ValueRef::String(timestamp) => parse_rfc3339_millis(timestamp, name),
        other => InvalidFuncArgsSnafu {
            err_msg: format!(
                "{name} must be an Int64 epoch-millisecond value or a single-quoted RFC 3339 \
                 timestamp, actual type: {:?}",
                other.data_type()
            ),
        }
        .fail(),
    }
}

/// Converts an RFC 3339 timestamp with an explicit offset to epoch milliseconds.
fn parse_rfc3339_millis(timestamp: &str, name: &str) -> Result<i64> {
    // The engine's standard RFC 3339 parser: fixed-width zero-padded fields, `T`
    // (or `t`, or one space) and an explicit offset. A timestamp without an
    // offset names no instant, and no session time zone is applied here.
    let parsed = DateTime::parse_from_rfc3339(timestamp).map_err(|err| {
        InvalidFuncArgsSnafu {
            err_msg: format!(
                "{name} is not an RFC 3339 timestamp with an explicit offset: {timestamp}, {err}"
            ),
        }
        .build()
    })?;
    // A boundary is never rounded: a fractional second finer than one
    // millisecond has no exact epoch-millisecond value.
    ensure!(
        parsed.timestamp_subsec_nanos() % 1_000_000 == 0,
        InvalidFuncArgsSnafu {
            err_msg: format!(
                "{name} is finer than one millisecond: {timestamp}; truncating it would move the \
                 range boundary"
            ),
        }
    );
    // The offset decides the instant, so a non-UTC offset is converted rather
    // than reinterpreted as UTC.
    Ok(parsed.timestamp_millis())
}

/// Extracts a UTF-8 extension an answering flownode must have set.
fn response_extension(response: &api::v1::flow::FlowResponse, key: &str) -> Result<String> {
    let bytes = response
        .extensions
        .get(key)
        .ok_or_else(|| {
            BoxedError::new(PlainError::new(
                format!("flow response does not carry the `{key}` extension"),
                StatusCode::Internal,
            ))
        })
        .context(ExecuteSnafu)?;

    String::from_utf8(bytes.clone())
        .map_err(|err| {
            BoxedError::new(PlainError::new(
                format!("`{key}` extension of the flow response is not UTF-8: {err}"),
                StatusCode::Internal,
            ))
        })
        .context(ExecuteSnafu)
}

fn flow_audit_signature() -> Signature {
    // The flow name, then the two endpoints as Int64 epoch milliseconds or a quoted RFC
    // 3339 timestamp, then at most the two optional counts. Each count is an integer or
    // `NULL`, and the exact signatures keep a count an `Int64` (never a `Float64`) while
    // letting an explicit `NULL` reach the function as `NULL`.
    let endpoints = [ArrowDataType::Int64, ArrowDataType::Utf8];
    let counts = [ArrowDataType::Int64, ArrowDataType::Null];
    let mut sigs = Vec::new();
    for start in &endpoints {
        for end in &endpoints {
            sigs.push(TypeSignature::Exact(vec![
                ArrowDataType::Utf8,
                start.clone(),
                end.clone(),
            ]));
            for sample in &counts {
                sigs.push(TypeSignature::Exact(vec![
                    ArrowDataType::Utf8,
                    start.clone(),
                    end.clone(),
                    sample.clone(),
                ]));
                for attempts in &counts {
                    sigs.push(TypeSignature::Exact(vec![
                        ArrowDataType::Utf8,
                        start.clone(),
                        end.clone(),
                        sample.clone(),
                        attempts.clone(),
                    ]));
                }
            }
        }
    }

    Signature::one_of(sigs, Volatility::Immutable)
}

fn flow_backfill_signature() -> Signature {
    // Int64 epoch milliseconds or a quoted RFC 3339 timestamp for each endpoint;
    // either form may be used for either endpoint. Keep exact types so DataFusion
    // never coerces the integer literals to Float64.
    let endpoints = [ArrowDataType::Int64, ArrowDataType::Utf8];
    let mut sigs = Vec::with_capacity(endpoints.len() * endpoints.len());
    for start in &endpoints {
        for end in &endpoints {
            sigs.push(TypeSignature::Exact(vec![
                ArrowDataType::Utf8,
                start.clone(),
                end.clone(),
            ]));
        }
    }

    Signature::one_of(sigs, Volatility::Immutable)
}

fn flow_backfill_status_signature() -> Signature {
    Signature::uniform(1, vec![ArrowDataType::Utf8], Volatility::Immutable)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use datatypes::value::OrderedFloat;
    use session::context::Channel;
    use session::context::QueryContext;
    use session::context::QueryContextRef;

    use super::*;
    use crate::function::FunctionContext;
    use crate::function_factory::ScalarFunctionFactory;
    use crate::handlers::FlowServiceHandler;

    const ZERO_UTC_MILLIS: i64 = 1_735_689_600_000; // 2025-01-01T00:00:00Z

    /// One flow-admin call a UDF routed: catalog, flow, function, arguments.
    type AdminCall = (String, String, String, AdminArgs);

    /// Records the flow-admin calls a UDF routes and answers with `result`.
    #[derive(Clone, Default)]
    struct RecordingFlowService {
        calls: Arc<Mutex<Vec<AdminCall>>>,
        extensions: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    }

    impl RecordingFlowService {
        fn answer_with(&self, key: &str, value: &str) {
            self.extensions
                .lock()
                .unwrap()
                .insert(key.to_string(), value.as_bytes().to_vec());
        }

        fn take_calls(&self) -> Vec<AdminCall> {
            std::mem::take(&mut *self.calls.lock().unwrap())
        }
    }

    #[async_trait]
    impl FlowServiceHandler for RecordingFlowService {
        async fn flush(
            &self,
            _catalog: &str,
            _flow: &str,
            _ctx: QueryContextRef,
        ) -> Result<api::v1::flow::FlowResponse> {
            unimplemented!("neither backfill entry point flushes a flow")
        }

        async fn admin(
            &self,
            catalog: &str,
            flow: &str,
            function: &str,
            args: AdminArgs,
            _ctx: QueryContextRef,
        ) -> Result<api::v1::flow::FlowResponse> {
            self.calls.lock().unwrap().push((
                catalog.to_string(),
                flow.to_string(),
                function.to_string(),
                args,
            ));
            Ok(api::v1::flow::FlowResponse {
                extensions: self.extensions.lock().unwrap().clone(),
                ..Default::default()
            })
        }
    }

    #[test]
    fn test_flow_backfill_metadata() {
        let factory: ScalarFunctionFactory = FlowBackfillFunction::factory().into();
        let f = factory.provide(FunctionContext::mock());
        assert_eq!("flow_backfill", f.name());
        assert_eq!(ArrowDataType::Utf8, f.return_type(&[]).unwrap());
        assert_eq!(*f.signature(), flow_backfill_signature());

        let factory: ScalarFunctionFactory = FlowBackfillStatusFunction::factory().into();
        let f = factory.provide(FunctionContext::mock());
        assert_eq!("flow_backfill_status", f.name());
        assert_eq!(ArrowDataType::Utf8, f.return_type(&[]).unwrap());
        assert_eq!(*f.signature(), flow_backfill_status_signature());
    }

    #[test]
    fn test_flow_backfill_registration() {
        for name in ["flow_backfill", "flow_backfill_status"] {
            let factory = crate::function_registry::get_admin_function(name)
                .unwrap_or_else(|| panic!("{name} is not registered as an ADMIN function"));
            assert!(
                crate::function_registry::FUNCTION_REGISTRY
                    .get_function(name)
                    .is_none(),
                "{name} must not resolve through the ordinary scalar registry"
            );
            let function = factory.provide(FunctionContext::mock());
            assert_eq!(name, function.name());
            assert_eq!(ArrowDataType::Utf8, function.return_type(&[]).unwrap());
        }
    }

    #[test]
    fn test_parse_flow_name_defaults_to_current_catalog() {
        let testcases = [
            ("flow_name", ("greptime", "flow_name")),
            ("catalog.flow_name", ("catalog", "flow_name")),
        ];
        for (input, expected) in testcases.iter() {
            let result = parse_flow_name(
                &ValueRef::String(input),
                &QueryContext::arc(),
                "flow_backfill",
            )
            .unwrap();
            assert_eq!(*expected, (result.0.as_str(), result.1.as_str()));
        }
    }

    #[test]
    fn test_parse_flow_name_rejects_non_string() {
        let err = parse_flow_name(&ValueRef::Int64(1), &QueryContext::arc(), "flow_backfill")
            .unwrap_err();
        assert!(matches!(
            err,
            common_query::error::Error::UnsupportedInputDataType { .. }
        ));
    }

    /// The advisory `ADMIN flow_backfill` command an audit emits names one fully
    /// double-quoted `<catalog>.<flow>` target, and every supported connection
    /// dialect resolves it to exactly the pair the audit resolved.
    ///
    /// A target a dialect parses only as a prefix of itself is refused instead of
    /// being resolved with the rest silently dropped.
    #[test]
    fn test_parse_flow_name_reads_the_emitted_target_under_every_dialect() {
        use session::context::QueryContextBuilder;
        use sql::dialect::{MySqlDialect, PostgreSqlDialect};

        let greptime = QueryContext::arc();
        assert_eq!(
            parse_flow_name_arg("\"cat\".\"Orders\"", &greptime).unwrap(),
            ("cat".to_string(), "Orders".to_string())
        );
        let mysql: QueryContextRef = QueryContextBuilder::default()
            .sql_dialect(Arc::new(MySqlDialect {}))
            .build()
            .into();
        assert_eq!(
            parse_flow_name_arg("\"cat\".\"Orders\"", &mysql).unwrap(),
            ("cat".to_string(), "Orders".to_string())
        );
        let postgres: QueryContextRef = QueryContextBuilder::default()
            .sql_dialect(Arc::new(PostgreSqlDialect {}))
            .build()
            .into();
        assert_eq!(
            parse_flow_name_arg("\"cat\".cafe\u{301}", &postgres).unwrap(),
            ("cat".to_string(), "cafe\u{301}".to_string())
        );
        assert!(parse_flow_name_arg("\"cat\".cafe\u{301}", &greptime).is_err());
        for dialect in [&greptime, &mysql, &postgres] {
            assert!(
                parse_flow_name_arg("\"cat\".\"Orders\" trailing", dialect).is_err(),
                "a target that parses only as a prefix must be refused"
            );
        }
    }

    #[test]
    fn test_parse_millis_integer() {
        for millis in [-3_600_000, 0, 1000, i64::MAX, i64::MIN] {
            assert_eq!(
                millis,
                parse_millis(&ValueRef::Int64(millis), "startMillis").unwrap()
            );
        }
    }

    #[test]
    fn test_parse_millis_timestamp_with_offset() {
        // `Z`, an explicit zero offset, a non-UTC offset that names the same
        // instant, and a space instead of `T` are all the same boundary.
        for timestamp in [
            "2025-01-01T00:00:00Z",
            "2025-01-01T00:00:00+00:00",
            "2025-01-01T08:00:00+08:00",
            "2025-01-01 00:00:00+00:00",
            "2025-01-01 08:00:00+08:00",
        ] {
            assert_eq!(
                ZERO_UTC_MILLIS,
                parse_millis(&ValueRef::String(timestamp), "endMillis").unwrap(),
                "{timestamp}"
            );
        }
        // A whole-millisecond fraction is exact.
        assert_eq!(
            ZERO_UTC_MILLIS + 123,
            parse_millis(&ValueRef::String("2025-01-01T00:00:00.123Z"), "startMillis").unwrap()
        );
        // Below the epoch the boundary is floored by the parser, not shifted.
        assert_eq!(
            -1,
            parse_millis(&ValueRef::String("1969-12-31T23:59:59.999Z"), "startMillis").unwrap()
        );
    }

    #[test]
    fn test_parse_millis_rejects_sub_millisecond() {
        for timestamp in [
            "2025-01-01T00:00:00.0001Z",
            "2025-01-01T00:00:00.123456Z",
            "2025-01-01T00:00:00.000000001Z",
        ] {
            let err = parse_millis(&ValueRef::String(timestamp), "startMillis").unwrap_err();
            assert!(
                err.to_string().contains("finer than one millisecond"),
                "{timestamp}: {err}"
            );
        }
    }

    #[test]
    fn test_parse_millis_rejects_missing_offset_and_other_types() {
        for timestamp in [
            "2025-01-01T00:00:00",
            "2025-01-01 00:00:00",
            "not a timestamp",
        ] {
            let err = parse_millis(&ValueRef::String(timestamp), "startMillis").unwrap_err();
            assert!(
                err.to_string()
                    .contains("not an RFC 3339 timestamp with an explicit offset"),
                "{timestamp}: {err}"
            );
        }
        for value in [
            ValueRef::UInt64(1),
            ValueRef::Int32(1),
            ValueRef::Float64(OrderedFloat(1.0)),
            ValueRef::Null,
            ValueRef::Boolean(true),
        ] {
            let err = parse_millis(&value, "startMillis").unwrap_err();
            assert!(
                matches!(err, common_query::error::Error::InvalidFuncArgs { .. }),
                "{value:?}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn test_flow_backfill_rejects_wrong_arity_and_types() {
        let ctx = FunctionContext::mock();
        let handler = ctx.state.flow_service_handler.as_ref().unwrap();

        for params in [
            vec![],
            vec![ValueRef::String("flow")],
            vec![ValueRef::String("flow"), ValueRef::Int64(0)],
            vec![
                ValueRef::String("flow"),
                ValueRef::Int64(0),
                ValueRef::Int64(1),
                ValueRef::Int64(2),
            ],
        ] {
            let err = flow_backfill(handler, &ctx.query_ctx, &params)
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("expects 3 arguments"),
                "{params:?}: {err}"
            );
        }

        // A Float64 or Null endpoint is not an Int64 millisecond value nor a
        // quoted timestamp.
        for endpoint in [ValueRef::Float64(OrderedFloat(1.0)), ValueRef::Null] {
            let err = flow_backfill(
                handler,
                &ctx.query_ctx,
                &[ValueRef::String("flow"), endpoint, ValueRef::Int64(1)],
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, common_query::error::Error::InvalidFuncArgs { .. }),
                "{err}"
            );
        }

        for params in [vec![], vec![ValueRef::String("a"), ValueRef::String("b")]] {
            let err = flow_backfill_status(handler, &ctx.query_ctx, &params)
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("expects 1 argument"),
                "{params:?}: {err}"
            );
        }
        let err = flow_backfill_status(handler, &ctx.query_ctx, &[ValueRef::Int64(1)])
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            common_query::error::Error::UnsupportedInputDataType { .. }
        ));
    }

    #[tokio::test]
    async fn test_flow_backfill_routes_the_function_and_its_normalized_args() {
        let recorder = RecordingFlowService::default();
        recorder.answer_with(FLOW_ADMIN_RESULT_KEY, "attempt-1");
        let handler: FlowServiceHandlerRef = Arc::new(recorder.clone());
        let ctx = QueryContext::arc();

        // One endpoint is an Int64 and the other an RFC 3339 literal: both reach
        // the flownode as the same normalized epoch-millisecond string.
        let value = flow_backfill(
            &handler,
            &ctx,
            &[
                ValueRef::String("catalog.flow"),
                ValueRef::Int64(-1000),
                ValueRef::String("1970-01-01T00:00:01Z"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(Value::from("attempt-1"), value);
        assert_eq!(
            vec![(
                "catalog".to_string(),
                "flow".to_string(),
                FLOW_BACKFILL.to_string(),
                AdminArgs::Legacy(vec!["-1000".to_string(), "1000".to_string()]),
            )],
            recorder.take_calls()
        );

        // The status entry point names its own function and carries no argument.
        recorder.answer_with(FLOW_ADMIN_RESULT_KEY, "null");
        let value = flow_backfill_status(&handler, &ctx, &[ValueRef::String("flow")])
            .await
            .unwrap();
        assert_eq!(Value::from("null"), value);
        assert_eq!(
            vec![(
                "greptime".to_string(),
                "flow".to_string(),
                FLOW_BACKFILL_STATUS.to_string(),
                AdminArgs::Legacy(vec![]),
            )],
            recorder.take_calls()
        );
    }

    #[tokio::test]
    async fn test_missing_extension_is_execute_error() {
        let ctx = FunctionContext::mock();
        let handler = ctx.state.flow_service_handler.as_ref().unwrap();

        // The mock handler answers without extensions.
        let err = flow_backfill(
            handler,
            &ctx.query_ctx,
            &[
                ValueRef::String("catalog.flow"),
                ValueRef::Int64(-1000),
                ValueRef::Int64(1000),
            ],
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, common_query::error::Error::Execute { .. }),
            "{err}"
        );
        assert!(err.to_string().contains(FLOW_ADMIN_RESULT_KEY), "{err}");

        let err = flow_backfill_status(handler, &ctx.query_ctx, &[ValueRef::String("flow")])
            .await
            .unwrap_err();
        assert!(
            matches!(err, common_query::error::Error::Execute { .. }),
            "{err}"
        );
        assert!(err.to_string().contains(FLOW_ADMIN_RESULT_KEY), "{err}");
    }

    #[tokio::test]
    async fn test_missing_flow_service() {
        let factory: ScalarFunctionFactory = FlowBackfillFunction::factory().into();
        let binding = factory.provide(FunctionContext::default());
        let f = binding.as_async().unwrap();

        let args = vec![
            datafusion_expr::ColumnarValue::Scalar(datafusion_common::ScalarValue::Utf8(Some(
                "flow".to_string(),
            ))),
            datafusion_expr::ColumnarValue::Scalar(datafusion_common::ScalarValue::Int64(Some(0))),
            datafusion_expr::ColumnarValue::Scalar(datafusion_common::ScalarValue::Int64(Some(1))),
        ];
        let arg_fields = vec![
            Arc::new(arrow::datatypes::Field::new(
                "arg_0",
                ArrowDataType::Utf8,
                false,
            )),
            Arc::new(arrow::datatypes::Field::new(
                "arg_1",
                ArrowDataType::Int64,
                false,
            )),
            Arc::new(arrow::datatypes::Field::new(
                "arg_2",
                ArrowDataType::Int64,
                false,
            )),
        ];

        let result = f
            .invoke_async_with_args(datafusion::logical_expr::ScalarFunctionArgs {
                args,
                arg_fields,
                return_field: Arc::new(arrow::datatypes::Field::new(
                    "result",
                    ArrowDataType::Utf8,
                    true,
                )),
                number_rows: 1,
                config_options: Arc::new(datafusion_common::config::ConfigOptions::default()),
            })
            .await
            .unwrap_err();
        assert_eq!(
            "Execution error: Missing FlowServiceHandler, not expected",
            result.to_string()
        );
    }

    /// Invokes `factory` the way the ADMIN executor does and returns its error.
    async fn invoke_error(
        factory: ScalarFunctionFactory,
        func_ctx: FunctionContext,
        args: Vec<datafusion_expr::ColumnarValue>,
    ) -> datafusion_common::DataFusionError {
        let function = factory.provide(func_ctx);
        let function = function.as_async().unwrap();
        let arg_fields = args
            .iter()
            .map(|arg| Arc::new(arrow::datatypes::Field::new("arg", arg.data_type(), true)))
            .collect::<Vec<_>>();

        function
            .invoke_async_with_args(datafusion::logical_expr::ScalarFunctionArgs {
                args,
                arg_fields,
                return_field: Arc::new(arrow::datatypes::Field::new(
                    "result",
                    ArrowDataType::Utf8,
                    true,
                )),
                number_rows: 1,
                config_options: Arc::new(datafusion_common::config::ConfigOptions::default()),
            })
            .await
            .unwrap_err()
    }

    #[tokio::test]
    async fn test_malformed_timestamp_keeps_its_invalid_arguments_status() {
        let error = invoke_error(
            FlowBackfillFunction::factory().into(),
            FunctionContext::mock(),
            vec![
                datafusion_expr::ColumnarValue::Scalar(datafusion_common::ScalarValue::Utf8(Some(
                    "flow".to_string(),
                ))),
                datafusion_expr::ColumnarValue::Scalar(datafusion_common::ScalarValue::Utf8(Some(
                    "bad-date".to_string(),
                ))),
                datafusion_expr::ColumnarValue::Scalar(datafusion_common::ScalarValue::Int64(
                    Some(1000),
                )),
            ],
        )
        .await;

        assert!(
            matches!(error, datafusion_common::DataFusionError::External(_)),
            "{error}"
        );
        assert_eq!(
            StatusCode::InvalidArguments,
            common_query::error::datafusion_status_code::<common_query::error::Error>(&error, None)
        );
        assert!(error.to_string().contains("RFC 3339"), "{error}");
    }

    #[tokio::test]
    async fn test_session_in_another_catalog_is_denied_by_status() {
        // `ensure_greptime!` runs before the flow name is parsed; its status survives.
        let func_ctx = FunctionContext {
            query_ctx: Arc::new(QueryContext::with_channel(
                "other_catalog",
                "public",
                Channel::Postgres,
            )),
            state: Arc::new(crate::state::FunctionState::mock()),
        };

        let error = invoke_error(
            FlowBackfillStatusFunction::factory().into(),
            func_ctx,
            vec![datafusion_expr::ColumnarValue::Scalar(
                datafusion_common::ScalarValue::Utf8(Some("flow".to_string())),
            )],
        )
        .await;

        assert_eq!(
            StatusCode::PermissionDenied,
            common_query::error::datafusion_status_code::<common_query::error::Error>(&error, None)
        );
    }

    #[tokio::test]
    async fn test_flow_audit_keeps_an_omitted_sample_and_a_null_apart() {
        let recorder = RecordingFlowService::default();
        recorder.answer_with(FLOW_ADMIN_RESULT_KEY, "{\"status\":\"ok\"}");
        let handler: FlowServiceHandlerRef = Arc::new(recorder.clone());
        let ctx = QueryContext::arc();
        let endpoints = [ValueRef::Int64(0), ValueRef::Int64(1000)];

        // An omitted fourth argument is simply absent: the answering node applies its own
        // default sample instead of this entry inventing one.
        let value = flow_audit(
            &handler,
            &ctx,
            &[
                ValueRef::String("flow"),
                endpoints[0].clone(),
                endpoints[1].clone(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(Value::from("{\"status\":\"ok\"}"), value);
        assert_eq!(
            vec![(
                "greptime".to_string(),
                "flow".to_string(),
                FLOW_AUDIT.to_string(),
                AdminArgs::Typed(vec![AdminArg::value("0"), AdminArg::value("1000")]),
            )],
            recorder.take_calls()
        );

        // An explicit NULL is the whole range, and it travels as NULL.
        flow_audit(
            &handler,
            &ctx,
            &[
                ValueRef::String("flow"),
                endpoints[0].clone(),
                endpoints[1].clone(),
                ValueRef::Null,
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            vec![(
                "greptime".to_string(),
                "flow".to_string(),
                FLOW_AUDIT.to_string(),
                AdminArgs::Typed(vec![
                    AdminArg::value("0"),
                    AdminArg::value("1000"),
                    AdminArg::Null,
                ]),
            )],
            recorder.take_calls()
        );

        // A count that is not a positive integer is refused here, before any node is asked.
        for bad in [ValueRef::String("all"), ValueRef::Int64(0)] {
            let err = flow_audit(
                &handler,
                &ctx,
                &[
                    ValueRef::String("flow"),
                    endpoints[0].clone(),
                    endpoints[1].clone(),
                    bad,
                ],
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, common_query::error::Error::InvalidFuncArgs { .. }),
                "{err}"
            );
        }
        assert!(recorder.take_calls().is_empty());
    }
}
