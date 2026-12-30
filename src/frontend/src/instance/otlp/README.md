# OTLP trace ingestion

This directory owns the frontend orchestration for OTLP trace ingestion. It
starts after the HTTP server has decoded an OTLP protobuf request and ends after
the main trace table and its derived lookup tables have been written.

The responsibility is split across crates:

- `servers` decodes OTLP requests, parses spans, and converts spans into row
  insert requests;
- this module chunks requests, reconciles v1 schemas, writes rows, handles
  fallback, and accounts for accepted and rejected spans;
- `operator` creates or extends trace tables and performs the inserts.

## End-to-end path

```mermaid
flowchart TD
    A["POST /v1/otlp/v1/traces<br/>OTLP protobuf"] --> B["HTTP handler<br/>decode, select table and pipeline"]
    B --> C["Instance::traces<br/>permission and interceptor"]
    C --> D["Derive trace conventions<br/>parse resource/scope groups"]
    D --> E["Chunk spans across groups"]
    E --> F{"Trace pipeline"}

    F -->|greptime_trace_v0| G["v0 conversion<br/>fixed columns and JSON attributes"]
    F -->|greptime_trace_v1| H["v1 conversion<br/>flattened dynamic attributes"]
    F -->|greptime_trace_v2| T["v2 conversion<br/>fixed columns and JSON2 attributes"]
    H --> I["Collect request-wide schema observations"]
    I --> J["Resolve types, prevalidate rewrites,<br/>apply DDL, and recheck table schema"]

    G --> K["Write main-table chunks"]
    T --> K
    J --> K
    K --> L{"Chunk result"}
    L -->|success| M["Accept spans and collect<br/>service/operation data"]
    L -->|deterministic failure| N["Retry spans individually"]
    L -->|discard| O["Count rejected spans"]
    L -->|propagate| P["Return a request error"]
    N --> M
    N --> O

    M --> Q["Write &lt;table&gt;_services and<br/>&lt;table&gt;_operations"]
    O --> R["Build TraceIngestOutcome"]
    Q --> R
    R --> S["HTTP full success,<br/>partial success, or failure"]
```

### 1. HTTP ingress

The route is registered as `POST /v1/otlp/v1/traces` in
[`servers/src/http.rs`](../../../../servers/src/http.rs). The handler in
[`servers/src/http/otlp.rs`](../../../../servers/src/http/otlp.rs):

1. accepts protobuf OTLP payloads and rejects JSON content types;
2. selects the main table, defaulting to `opentelemetry_traces`;
3. resolves the requested pipeline; and
4. calls `OpenTelemetryProtocolHandler::traces`.

The trace converter accepts the internal `greptime_trace_v0`,
`greptime_trace_v1`, and `greptime_trace_v2` pipelines. Their `PipelineWay` variants are defined in
[`pipeline/src/manager.rs`](../../../../pipeline/src/manager.rs).

### 2. Parse and chunk

[`Instance::traces`](../otlp.rs) checks the OTLP permission, runs the protocol
interceptor, derives the semantic-convention version, and parses the request.
The parser in
[`servers-api/src/otlp/trace/span.rs`](../../../../servers-api/src/otlp/trace/span.rs)
produces one `TraceSpanGroup` per resource/scope pair.

After permission checks, admission counts all spans in the request once per
database. Chunks, schema retries, and derived lookup-table writes retain that
admission; their actual writes still contribute WCU accounting.

`ingest_trace_spans` in [`trace_ingest.rs`](trace_ingest.rs) splits the spans of
all resource/scope groups in the request into owned chunks; a chunk can mix
groups because every span carries its own resource and scope attributes.
`trace_ingest_chunk_size` defaults to 512; setting
it to 0 disables splitting. The option is defined in
[`service_config/otlp.rs`](../../service_config/otlp.rs).

### 3. Convert the selected trace model

| Model | Conversion and storage shape | Frontend behavior |
| --- | --- | --- |
| v0 | [`trace/v0.rs`](../../../../servers-api/src/otlp/trace/v0.rs) writes a fixed span schema and keeps span, scope, and resource attributes in JSON columns. | Converts and writes one chunk at a time through the legacy log insertion path. |
| v1 | [`trace/v1.rs`](../../../../servers-api/src/otlp/trace/v1.rs) flattens OTLP attributes into dynamic columns and records the value types seen in each chunk. | Scans chunks one at a time to build a request-wide schema plan, then materializes and writes one chunk at a time. |
| v2 | [`trace/v2.rs`](../../../../servers-api/src/otlp/trace/v2.rs) writes one row per span with fixed columns and preserves resource, scope, and span attributes in JSON2 columns. | Converts and writes fixed-schema chunks without dynamic-column reconciliation. |

V2 stores span events and links as JSON arrays in the `span_events` and
`span_links` columns, respectively. Both columns use JSONB encoding. If a span
has no events or no links, the corresponding column contains an empty array (`[]`).

V2 always creates the nullable `service_name` tag and reads it only from the
`service.name` resource attribute. It rejects out-of-range start/end timestamps
before writing. A conversion failure isolates invalid spans and writes the
remaining chunk; a storage failure propagates without retry because it may have
partially committed. V1 and v2 requests cannot write to a table stamped with the
other model, including through automatic schema alteration.

Consequently, v1 chunks from one request can have different schemas: attribute
keys are data-dependent. The request-wide plan reconciles compatible column
observations across all chunks. The v0 main-table schema is comparatively fixed.

The v1 converter intentionally uses `write_column_unchecked` from
[`row_writer.rs`](../../../../servers-api/src/row_writer.rs) to preserve the original
dynamic values instead of making the first value in a chunk decide the column
type. `MultiTableData` later pads sparse rows to the completed chunk schema. The
frontend schema planner is the validation and reconciliation boundary.

## Trace v1 schema reconciliation

The v1 path performs these steps before the normal chunk writes:

1. Convert each chunk into a temporary `RowInsertRequest` and a
   `TraceBatchSchema` that records observed scalar types, sparse row presence,
   and binary logical types. Drop the dense request after collecting its
   lightweight schema observations.
2. Split a chunk into single-span planning units if one column contains both
   raw OTLP bytes and arrays or key-value lists encoded as JSONB. Both use
   protobuf `BinaryValue`, but a Greptime column cannot represent both logical
   schemas. Only the spans whose logical types conflict are removed from the
   request-wide plan; the other spans keep contributing to it.
3. Aggregate the compatible observations into `TraceRequestSchema` and
   compare them with the existing table schema and the fixed types in
   [`trace_semconv.rs`](trace_semconv.rs).
4. Select a stable target type. Existing table types are authoritative when the
   incoming values can be coerced. New columns use all remaining request
   observations.
   The supported existing-column widening is `Int64` to `Float64`.
5. Use `prepare_trace_column_rewrites` in
   [`trace_types.rs`](trace_types.rs) to precompute every coercion without
   mutating rows. A chunk whose coercion cannot be prepared is split into
   single-span planning units; only spans that still fail are removed from the
   request-wide plan, so invalid data cannot contribute to persistent DDL.
6. Create the table or add missing columns with `ensure_trace_table_on_demand`,
   and widen planned numeric columns. The implementation is in
   [`operator/src/insert.rs`](../../../../operator/src/insert.rs).
7. Read and plan against the table schema again after DDL to account for
   concurrent creates or alters. Then rematerialize, rewrite, and write one
   chunk at a time. If the schema does not converge, affected chunks use the
   per-request reconciliation path.

This ordering keeps conversion failures atomic: rows are not partly rewritten,
and columns from an invalid chunk are not added to the table before that chunk
falls back.

## Writes, fallback, and accounting

Schema planning and request reconciliation happen before a main-table write.
`classify_trace_prewrite_failure` in [`trace_ingest.rs`](trace_ingest.rs)
determines the next action when that preparation fails:

| Reaction | Behavior |
| --- | --- |
| `RetryPerSpan` | Prepare and write each span independently. Successful spans are accepted; deterministic per-span preparation failures are rejected. |
| `DiscardChunk` | Do not retry the chunk at span granularity. Count every span in the chunk as rejected. |
| `Propagate` | Return retryable or unclassified failures instead of reporting a partial success. Retry hints take precedence over status-code classification. |

Span-specific invalid values are isolated before request-wide schema planning.
Therefore, a deterministic error that escapes request-wide preparation rejects
all remaining spans instead of repeating the same global failure per span.

Once a main-table write is dispatched, any returned error is propagated. The
distributed insert may have committed writes on some peers before another peer
failed, so retrying or rejecting the whole chunk would risk duplicate data or
incorrect accounting.

Accounting follows the main-table write:

- a span is accepted only after its main-table insert is confirmed;
- only accepted spans contribute service and operation rows;
- auxiliary rows are deduplicated and written afterwards to
  `<main_table>_services` and `<main_table>_operations`;
- auxiliary rows accumulated by earlier successful chunks are still flushed
  before a later main-table error is returned;
- an auxiliary-table failure adds failure detail but does not change the
  accepted or rejected span counts; and
- failure details are bounded before they are folded into `TraceIngestOutcome`.

A cache shared by each frontend's `Instance` clones skips previously confirmed
auxiliary writes for v0, v1, and v2. `otlp.trace_aux_cache_size` sets an estimated
memory budget across all catalogs, schemas, and trace tables on each frontend.
By default, the budget is 1/128 of the pod's cgroup memory limit or total host
memory, with a minimum of `32MiB`. If memory detection is unavailable, it uses
`32MiB`. An explicit size overrides this default; `0` disables caching.
The estimate includes key structs and allocated string capacity, charging shared
table names per entry. It excludes cache and allocator overhead, so it is not a
strict process-memory limit. Changes take effect on frontend or standalone
restart. There is no time-based expiry.
Services and operations are cached independently. Only a successful
auxiliary write populates the cache. Auxiliary writes always bypass batching,
including when main spans use asynchronous batching. Failures, eviction,
frontend restarts, and concurrent misses can cause repeat writes. Write cost
reflects only the writes actually performed.

`greptime_frontend_cache_hit{type="otlp_trace_aux"}` and
`greptime_frontend_cache_miss{type="otlp_trace_aux"}` count distinct service and
operation keys at the first cache check in each request.
Requests with auxiliary admission count before acquiring a slot; other requests
count when preparing auxiliary writes. Admission and write rechecks do not count.
When the cache is disabled, all checked keys count as misses.

Successful auxiliary writes with `skip_wal` enabled are cached too. If a
datanode crashes before flushing those rows while the frontend survives, the
cache can suppress their recreation, even by later WAL-enabled requests, until
eviction or frontend restart. Missing service/operation discovery rows in this
case are an accepted limitation; the cache does not guarantee durability beyond
the write's WAL policy.

With asynchronous main-table batching, the response still acknowledges queue
admission. A frontend task waits for the storage results and writes auxiliary
rows only for successful chunks. Failed chunks do not populate the auxiliary
tables or cache. Deferred auxiliary failures are logged; they cannot change an
already returned response. Deferred writes retain the original request's row
admission, and their write cost is not included in the early response.

Async trace requests with cache misses acquire one shared auxiliary-work slot
before submitting main chunks. Each frontend limits these requests separately
from main-table batching, using `pending_rows_batcher.max_inflight_requests`.
The slot is held through auxiliary completion, including failures. Requests
whose service/operation entries are all cached bypass this admission and need
no deferred task. Cache lookups and updates hold no lock across storage writes.

The auxiliary tables are ingestion-managed. When caching is enabled, manual
`DROP`, `TRUNCATE`, `DELETE`, or other mutations require clearing the affected
caches or restarting all serving frontends before relying on ingestion to
populate the lookup rows again.
There is no automatic invalidation or public cache-clear command. In v0, fewer
duplicate rows are appended; distinct service/operation lookup results remain
the same.

A rejection detail carries the failing cause, not just a status code, so an
unusable attribute value names its column, source value, and target type. Repeats
of the same `(site, cause)` collapse into one entry with an occurrence count, and
only a fixed number of distinct entries is retained; failures past that limit are
counted but their causes are dropped, which keeps the state bounded regardless of
how many distinct bad values a request carries.

A request that rejects every span is logged at warn level. A partial success is
logged at debug level only: it repeats every export interval while the sender
keeps emitting the value, and its detail already reaches the sender through the
OTLP partial-success message.

Finally, the HTTP handler returns:

- full success when there are no rejected spans or failure details;
- OTLP partial success when spans were rejected or auxiliary/fallback details
  were recorded; or
- HTTP `400 Bad Request` when no span was accepted and at least one was
  rejected.

A propagated error bypasses that outcome and fails the request.

## Code map

| Area | Entry point |
| --- | --- |
| HTTP route and response mapping | [`servers/src/http/otlp.rs`](../../../../servers/src/http/otlp.rs) |
| Frontend protocol handler | [`instance/otlp.rs`](../otlp.rs) |
| Chunking, v1 planning, writes, fallback, accounting | [`trace_ingest.rs`](trace_ingest.rs) |
| Reconciliation decisions and atomic value rewrites | [`trace_types.rs`](trace_types.rs) |
| Semantic-convention fixed types | [`trace_semconv.rs`](trace_semconv.rs) |
| OTLP span parsing | [`servers-api/src/otlp/trace/span.rs`](../../../../servers-api/src/otlp/trace/span.rs) |
| v0 and v1 row conversion | [`servers-api/src/otlp/trace`](../../../../servers-api/src/otlp/trace.rs) |
| Trace-aware table creation and inserts | [`operator/src/insert.rs`](../../../../operator/src/insert.rs) |
