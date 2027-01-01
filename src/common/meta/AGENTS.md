# common-meta — Agent & Contributor Guide

Navigation map for `src/common/meta`. Repo-wide invariants:
[`.agents/architecture-invariants.md`](../../../.agents/architecture-invariants.md).

`common-meta` contains shared metadata keys and values, KV backends, caches,
and durable DDL procedures. Metasrv process and service wiring live in
`src/meta-srv`.

## Module map

| Area | Path | Entry point |
| --- | --- | --- |
| Affinity | `src/common/meta/src/affinity.rs` | Requirements, reference resolution, node matching, and allocation-context provider |
| Metadata model | `src/common/meta/src/key.rs`, `src/common/meta/src/key/` | Typed keys, values, and `TableMetadataManager` |
| KV storage | `src/common/meta/src/kv_backend.rs`, `src/common/meta/src/kv_backend/` | `KvBackend`, transactions, memory/etcd/RDS backends |
| DDL procedures | `src/common/meta/src/ddl.rs`, `src/common/meta/src/ddl/`, `src/common/meta/src/ddl_manager.rs` | Durable DDL state machines and task dispatch |
| Caches | `src/common/meta/src/cache.rs`, `src/common/meta/src/cache/`, `src/common/meta/src/cache_invalidator.rs` | Metadata caches and invalidation |
| RPC types | `src/common/meta/src/rpc.rs`, `src/common/meta/src/rpc/` | Shared metasrv request/response types |
| Recovery | `src/common/meta/src/reconciliation.rs`, `src/common/meta/src/reconciliation/` | Catalog/table/region reconciliation |

## Change coupling

- Key/value encoding changes require backward-compatible decoding and a case in
  `tests/compatibility/`.
- Multi-key metadata changes must preserve transaction boundaries and cache
  invalidation.
- `TableMetadataManager::update_leader_region_status` and `RegionRoute::set_leader_staging`
  issue an ownership term when they mark a leader as downgrading or remove that mark. Other
  route rewrites by procedures, including the switch to the migration target and leaving
  staging, keep the current term, so start them from the current routes. The metadata CLI
  takes the ownership of each region from the submitted route.
- Procedure changes must preserve persisted state and `TYPE_NAME`; new
  procedures need loader registration in `src/common/meta/src/ddl_manager.rs`.
- Database drops persist bounded logical-table batches before deleting metadata.
  Replays must finish cache invalidation even after table-name keys are gone;
  physical-region removal follows the logical phase. Keep the legacy single-table
  executor readable for in-flight procedures from older versions.
- The answer of a datanode to a drop doesn't prove that the region is gone: it deletes the files in
  the background, and reports success for a region that isn't open. So `DROP TABLE` and `DROP
  DATABASE` write a record with `DroppedTableManager::record` before they change the metadata of a
  mito or metric physical table that they drop for good, and
  `src/common/meta/src/dropped_table_gc.rs` deletes what is left, on the metasrv leader and in
  standalone, whatever `gc.enable` says. The cleanup finds the regions from the record alone, and
  skips a table that still exists or can be restored. A drop with a retention deletes the record of
  an earlier failed drop.
- Marker-style table options that no region consumes (`greptime.semantic.*`,
  `repartition.column.hint`) go through `AnnotationFamily` in
  `src/table/src/requests.rs` — classification, validation, logical-table
  eligibility, and the metadata-only alter flow come with it. Do not add
  per-option special cases to the alter conversion or DDL routing.
- Create-table preparation obtains allocation inputs from the optional query
  provider in `DdlContext`. Install providers before registering procedure
  loaders so restored procedures use the same runtime dependencies. Affinity
  requirements and fallback policy are runtime inputs, not persisted fields.
- `KvBackend` behavior changes should extend the shared tests in
  `src/common/meta/src/kv_backend/test.rs`.

## Testing

```bash
cargo nextest run -p common-meta
```

Backend-specific coverage may also need `pg_kvbackend` or `mysql_kvbackend`.

`test_util::etcd_certs_dir` and `test_util::test_certs_dir` resolve fixture
certificates using `CARGO_MANIFEST_DIR` at **run time** (`std::env::var`, not `env!`).
`cargo nextest run` sets it; direct test-binary execution requires setting the
variable to the crate directory. Run this example from the repository root:

```bash
CARGO_MANIFEST_DIR="$PWD/src/common/meta" ./target/debug/deps/<test_binary>
```
