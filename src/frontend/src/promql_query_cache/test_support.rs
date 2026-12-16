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

//! Scaffolding shared by the rollup-cache tests.

// A `--features testing` build compiles this module without the tests that use it.
#![allow(dead_code)]

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common_recordbatch::{RecordBatch, RecordBatches};
use datatypes::arrow::array::{Int64Array, TimestampMillisecondArray};
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, Schema};
use datatypes::vectors::{Int64Vector, TimestampMillisecondVector, VectorRef};
use promql_parser::parser::{EvalStmt, parse};
use query::promql::label_values::signed_millis_since_epoch;
use query::promql::window::WindowGrid;
use table::metadata::TableId;

use super::{
    PlanSchema, PromqlRollupCache, PromqlRollupCacheConfig, QueryIdentity, QueryRoute, TimeChunk,
};

/// One minute, the step every test statement evaluates on.
pub(crate) const STEP_MS: i64 = 60_000;
/// The points one fixed-width test span holds.
pub(crate) const SPAN_STEPS: i64 = 20;
/// The width of one fixed-width test span.
pub(crate) const SPAN_MS: i64 = SPAN_STEPS * STEP_MS;
/// A five-minute-aligned instant, standing in for 10:00.
pub(crate) const HEAD_MS: i64 = 36_000_000;
/// The id the table every test names resolves to.
pub(crate) const TABLE_ID: TableId = 1024;
/// The ttl every test configures.
pub(crate) const TTL: Duration = Duration::from_secs(3_600);

/// `ms` milliseconds from the epoch, on either side of it.
pub(crate) fn at(ms: i64) -> SystemTime {
    let duration = Duration::from_millis(ms.unsigned_abs());
    if ms >= 0 {
        UNIX_EPOCH + duration
    } else {
        UNIX_EPOCH - duration
    }
}

/// The millisecond instant `time` names.
pub(crate) fn millis(time: SystemTime) -> i64 {
    signed_millis_since_epoch(time).unwrap()
}

/// The half-open span of `points` grid points starting at `start_ms`.
pub(crate) fn span(start_ms: i64, points: i64) -> TimeChunk {
    TimeChunk::new(start_ms, start_ms + points * STEP_MS)
}

/// The points of the tests' one-minute grid inside `span`.
pub(crate) fn points_in(span: TimeChunk) -> Vec<i64> {
    (span.start_ms()..span.end_ms())
        .step_by(STEP_MS as usize)
        .collect()
}

/// A statement from `start_ms` to `end_ms` (inclusive), stepping `step_ms`.
pub(crate) fn stmt_between(expr: &str, start_ms: i64, end_ms: i64, step_ms: i64) -> EvalStmt {
    EvalStmt {
        expr: parse(expr).expect("the expression parses"),
        start: at(start_ms),
        end: at(end_ms),
        interval: Duration::from_millis(step_ms.unsigned_abs()),
        lookback_delta: Duration::from_secs(300),
    }
}

/// A statement of `points` points from `start_ms`, stepping `step_ms`.
pub(crate) fn stmt_from(expr: &str, start_ms: i64, points: u64, step_ms: i64) -> EvalStmt {
    let end_ms = start_ms + (points as i64 - 1) * step_ms;
    stmt_between(expr, start_ms, end_ms, step_ms)
}

/// The points of `stmt`'s evaluation grid, in order.
pub(crate) fn grid_points(stmt: &EvalStmt) -> Vec<i64> {
    let grid = WindowGrid::of(stmt).expect("a statement is on a grid");
    (0..grid.points())
        .map(|index| grid.point_ms(index).expect("the point fits"))
        .collect()
}

/// The test identity.
pub(crate) fn identity() -> QueryIdentity {
    QueryIdentity {
        tenant: "greptime".to_string(),
        catalog: "greptime".to_string(),
        schema: "public".to_string(),
        query: "rate(http_requests_total[5m])".to_string(),
        source_table: "http_requests_total".to_string(),
        table_id: TABLE_ID,
        step_ms: STEP_MS,
        lookback_ms: 300_000,
        route: QueryRoute::Legacy,
        output_schema: PlanSchema::of(&ArrowSchema::new(vec![Field::new(
            "point",
            ArrowDataType::Int64,
            false,
        )])),
        alias: None,
        read_preference: None,
    }
}

/// The test identity, with `query` as its query text.
pub(crate) fn identity_of(query: &str) -> QueryIdentity {
    QueryIdentity {
        query: query.to_string(),
        ..identity()
    }
}

/// The test identity, shared as a request shares it.
pub(crate) fn shared() -> Arc<QueryIdentity> {
    Arc::new(identity())
}

/// A cache whose tail is empty, so every point of a historical statement is cacheable.
pub(crate) fn cache() -> PromqlRollupCache {
    let config = PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, TTL)
        .expect("the test configuration is valid");
    PromqlRollupCache::new(config)
}

/// One row per point of `points`, stamped with the point and holding it as an integer too.
pub(crate) fn rows_at(points: &[i64]) -> RecordBatches {
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new(
            "greptime_timestamp",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        ),
        ColumnSchema::new("point", ConcreteDataType::int64_datatype(), false),
    ]));
    let columns: Vec<VectorRef> = vec![
        Arc::new(TimestampMillisecondVector::from_vec(points.to_vec())),
        Arc::new(Int64Vector::from_vec(points.to_vec())),
    ];
    RecordBatches::try_new(
        schema.clone(),
        vec![RecordBatch::new(schema, columns).unwrap()],
    )
    .unwrap()
}

/// One row per grid point of `stmt`.
pub(crate) fn rows_of(stmt: &EvalStmt) -> RecordBatches {
    rows_at(&grid_points(stmt))
}

/// One row per point of `span`.
pub(crate) fn rows_in(span: TimeChunk) -> RecordBatches {
    rows_at(&points_in(span))
}

/// One row per element of `instants`, stamped with it and carrying `value`, so two fills of
/// one span are told apart by the value they hold.
pub(crate) fn rows_marked(instants: &[i64], value: i64) -> RecordBatches {
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new(
            "greptime_timestamp",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        ),
        ColumnSchema::new("value", ConcreteDataType::int64_datatype(), false),
    ]));
    let columns: Vec<VectorRef> = vec![
        Arc::new(TimestampMillisecondVector::from_vec(instants.to_vec())),
        Arc::new(Int64Vector::from_vec(vec![value; instants.len()])),
    ];
    RecordBatches::try_new(
        schema.clone(),
        vec![RecordBatch::new(schema, columns).unwrap()],
    )
    .unwrap()
}

/// The instants the rows of `rows` are stamped with, in row order.
pub(crate) fn instants(rows: &RecordBatches) -> Vec<i64> {
    let mut instants = Vec::new();
    for batch in rows.iter() {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("the rows are stamped in milliseconds");
        instants.extend(column.values().iter().copied());
    }
    instants
}

/// Every point a result holds, in row order.
pub(crate) fn points(result: &RecordBatches) -> Vec<i64> {
    let mut points = Vec::new();
    for batch in result.iter() {
        let column = batch
            .column_by_name("point")
            .expect("the result holds the point column")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("the point column is an integer column");
        points.extend(column.values().iter().copied());
    }
    points
}

/// The values the rows of `rows` carry, in row order.
pub(crate) fn marks(rows: &RecordBatches) -> Vec<i64> {
    let mut marks = Vec::new();
    for batch in rows.iter() {
        let column = batch
            .column_by_name("value")
            .expect("the rows carry a value")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("the value column is an integer column");
        marks.extend(column.values().iter().copied());
    }
    marks
}
