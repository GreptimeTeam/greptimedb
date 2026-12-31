# servers — Agent & Contributor Guide

Navigation map for `src/servers`. Repo-wide invariants:
[`.agents/architecture-invariants.md`](../../.agents/architecture-invariants.md).

`servers` owns network listeners and protocol translation. Database behavior is
provided through handler traits, mostly implemented by `frontend`.

## Module map

| Area | Path | Entry point |
| --- | --- | --- |
| Lifecycle | `src/servers-api/src/server.rs` | Shared `Server` trait |
| Handler boundary | `src/servers-api/src/query_handler.rs`, `src/servers-api/src/query_handler/` | Protocol-independent handler traits |
| gRPC / Flight | `src/servers/src/grpc.rs`, `src/servers/src/grpc/`, `src/servers-api/src/grpc/` | gRPC services, auth, cancellation, builders |
| HTTP | `src/servers/src/http.rs`, `src/servers/src/http/` | Routes, middleware, protocol endpoints, output formats |
| SQL protocols | `src/servers/src/mysql.rs`, `src/servers/src/mysql/`, `src/servers/src/postgres.rs`, `src/servers/src/postgres/` | MySQL/PostgreSQL servers and type conversion |
| Observability protocols | `src/servers-api/src/prom_remote_write/`, `src/servers-api/src/prometheus.rs`, `src/servers-api/src/otlp/`, `src/servers-api/src/otel_arrow.rs` | Prometheus and OpenTelemetry conversion |
| Exemplars | `src/servers-api/src/exemplar/`, `src/servers-api/src/exemplar.rs`, `src/servers/src/http/prom_store/exemplar.rs` | Shared row contract, millisecond query API, completion-aware metric/exemplar writes |
| Resources / TLS | `src/servers-api/src/request_memory_limiter.rs`, `src/servers-api/src/tls.rs`, `src/servers-api/src/addrs.rs` | Memory admission, TLS, listener addresses |

## Change coupling

- Handler trait changes require matching frontend and mock implementations.
- gRPC wire changes start in `greptime-proto`; update builders and handlers here
  after bumping it.
- Auth or `QueryContext` changes must cover HTTP, gRPC, MySQL, and PostgreSQL
  entry points. Admin HTTP authentication uses `http/authorize.rs` and requires
  the `metasrv.admin` permission action independently of database authorization.
- HTTP authentication (`check_http_auth` in `http/authorize.rs`) verifies
  credentials only without authorizing a schema. Single-schema routes enforce
  schema admission via `bind_schema_scope` or `select_database` (before mutating
  the context for query/form `db` parameters), while SQL endpoints authorize
  explicit schemas strictly and fall back to unselected `""` on omitted schema
  when `"public"` is denied or absent. MySQL `COM_INIT_DB` likewise calls
  `UserProvider::authorize` before mutating the session context.
- HTTP TLS lives in `http/listener.rs`, uses the shared `TlsOption` and gRPC
  enablement semantics, and applies to both frontend HTTP listeners.
- Internal frontend gRPC listeners set `Channel::Internal` in server-owned request
  extensions. Handlers preserve it through query execution and metering; client
  flow metadata does not grant an internal channel.
- Finite requests split by wire handlers (Prometheus batching and OpenTSDB
  summary/details) admit all rows before dispatch. Admission is process-local
  `QueryContext` state; never accept it from headers or serialized contexts.
- New protocols or externally visible routes also require frontend service and
  configuration wiring.
- PostgreSQL Arrow COPY (`postgres/copy_in/arrow.rs`) adapts IPC framing to the
  shared Flight `PutRecordBatchRequestStream`; preserve raw buffers for bulk
  routing and keep ingestion behavior in the existing frontend Flight handler.
- PostgreSQL Arrow COPY OUT (`postgres/copy_out.rs`) emits a plain Arrow IPC
  stream whose bytes must stay exactly what the COPY IN Arrow decoder accepts
  (nothing after the end-of-stream marker). It advertises wire format code 1
  like COPY IN but must bypass `CopyResponse::new`, which appends the PGCOPY
  trailer to every format-1 copy-out.

## Testing

```bash
cargo nextest run -p servers-api -p servers
```

Keep protocol translation here and permissions/database behavior in frontend.
Async table batching returns storage-completion futures with its early
acknowledgements. Keep completion reporting independent of the caller's lifetime.
Remote-write v2 keeps decoder reservations and per-request progress through queued
writes; error responses drain those writes before reporting partial counts.
Logical-table physical flushes retain partition columns in Arrow RPC payloads and
pass all region writes to the operator write dispatcher together; the dispatcher
owns peer resolution and retries. See `batcher/logical_table/region_write.rs`.

The decoder test embeds the wire fixture. The benchmark `benches/prom_decode.rs` resolves
`benches/write_request.pb.data` using `CARGO_MANIFEST_DIR` at **run time**
(`std::env::var`, not `env!`). `cargo nextest run` and `cargo bench` set it;
direct test/benchmark-binary execution requires setting it to the crate directory.
Run this example from the repository root:

```bash
CARGO_MANIFEST_DIR="$PWD/src/servers" ./target/debug/deps/<test_or_bench_binary>
```
