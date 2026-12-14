# operator — Agent & Contributor Guide

Navigation map for `src/operator`. Repo-wide invariants:
[`.agents/architecture-invariants.md`](../../.agents/architecture-invariants.md).

`operator` connects frontend statements and writes to query, catalog, metasrv,
and datanodes. It owns statement dispatch, DDL task conversion, and region-level
insert/delete routing.

## Module map

| Area | Path | Entry point |
| --- | --- | --- |
| Statements | `src/operator/src/statement.rs`, `src/operator/src/statement/` | `StatementExecutor` and per-statement handlers |
| Logical table export | `src/operator/src/statement/export_logical_tables.rs`, `src/operator/src/statement/export_logical_tables/` | One unordered physical scan to one file per table; see `exporter.rs` for table states and `memory.rs` for the waiting rules |
| Inserts | `src/operator/src/insert.rs`, `src/operator/src/bulk_insert.rs` | Insert, auto-create/alter, routing, dispatch |
| Deletes | `src/operator/src/delete.rs` | Delete conversion and dispatch |
| Write dispatch | `src/operator/src/write_dispatcher.rs` | Shared insert/delete/bulk dispatch, bounded retries, route refresh and write request rebuilding |
| Write request model | `src/operator/src/write_request.rs`, `src/operator/src/write_request/` | Single-region target extraction, row counts and process-local row attribution for prepared write requests |
| Request conversion | `src/operator/src/req_convert.rs`, `src/operator/src/req_convert/` | Table/row/column requests to region requests |
| Region requests | `src/operator/src/region_req_factory.rs` | Region-level DDL/DML request construction |
| Procedures | `src/operator/src/procedure.rs` | Metasrv procedure administration |
| Flow | `src/operator/src/flow.rs`, `src/operator/src/statement/ddl.rs` | Flow requests and internal mode selection |
| Write queue foundation | `src/operator/src/write_queue.rs`, `src/operator/src/write_queue/` | Memory budget and charge guards, queue lifecycle, settlement evidence, retry records and retained request ownership |

## Shared write request model

`write_request` contains request primitives shared by partitioning and dispatch.
It must not depend on `write_dispatcher` or `write_queue`.

## Write queue foundation

`write_queue` is a foundation layer only. It declares `ledger`, `state`,
`settlement` and `record`; dependencies point one way: `record` depends on
`ledger` and on the `write_request` helpers, and the still-absent completion
and admission layers will depend on `record` and `settlement`. `write_queue`
does not depend on `write_dispatcher`; request facts shared by the queue and
the dispatcher live in `write_request`. It provides no admission, completion,
queue store, replay runtime, worker, transport submission or frontend wiring,
and the queue is not operational. See `write_queue.rs` for the accounting and
settlement contracts.

## Change coupling

- New statement kinds usually touch parser/AST handling, frontend permission
  and interception, executor dispatch, and sqlness cases.
- DDL task changes require matching `common-meta`, metasrv, recovery, and
  compatibility updates. Distributed rolling upgrades proceed
  `metasrv -> datanode -> frontend`, so new frontend/operator DDL and DML
  requests may rely on `metasrv` and `datanode` upgrading first.
- Insert/delete conversion changes must cover both request formats, partition
  routing, and schema-on-write behavior.
- Flow creation changes must stay aligned with `src/flow/AGENTS.md` and
  `common-meta` flow metadata.

## Testing

```bash
cargo nextest run -p operator
cargo sqlness bare -t <case>
```

Check standalone and distributed routing when changing region dispatch.
Write retries operate on prepared region requests in `write_dispatcher`; keep
admission and Flow side effects outside retries, and preserve successful regions.
Process-local write attribution must follow the same row masks through batching
and retry repartitioning; only confirmed storage responses advance progress.

Write admission uses fallible `write_meter!` calls in `Inserter::do_request`
and `handle_bulk_insert`, before flow side effects and datanode dispatch. Bulk
records carry row counts and the request channel with zero WCU. Validate both
the default `meter-macros/noop` build and active metering when changing this path.
Finite requests split internally use `admit_write` / `admit_row_insert_batches`
before dispatch. Their database-scoped `QueryContext` admission prevents a second
row debit while `do_request` still records WCU for the actual writes.
Async table-batcher outputs carry storage completions in `OutputMeta`; keep
them when combining submissions so callers can distinguish admission from success.

### Write queue tests

- Keep module-local tests alongside their implementations in `ledger.rs`,
  `state.rs`, `settlement.rs`, `record.rs`, and `write_request.rs`; the
  `write_request/attribution.rs` tests cover row ownership, filtering and
  progress recording for `WriteAttribution`.
- Keep tests close to the ownership layer they exercise.
