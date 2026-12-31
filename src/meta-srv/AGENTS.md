# meta-srv — Agent & Contributor Guide

Navigation aid for `src/meta-srv`. Keep it short and point to code. Paths are
relative to the repo root.

Repo-wide rules that apply here: [`.agents/architecture-invariants.md`](../../.agents/architecture-invariants.md).

## What this crate does

Metasrv is the metadata and coordination service for distributed mode: it
persists cluster/table/region metadata, runs leader election, drives the
heartbeat loop that tracks cluster topology, and orchestrates distributed
procedures (DDL, region migration, repartition). Data models, the KV backend
abstraction, election, key encoding, and the DDL manager live in `common-meta`;
`meta-srv` implements the server, state machine, and control logic on top.

## Module map

| Module | Path | Purpose |
| --- | --- | --- |
| `bootstrap` | `src/meta-srv/src/bootstrap.rs` | Wires up KV backend, election, gRPC services, procedure manager |
| `metasrv` | `src/meta-srv/src/metasrv.rs`, `src/meta-srv/src/metasrv/builder.rs` | `Metasrv` struct, `MetasrvOptions`, `MetasrvBuilder`, startup |
| `state` | `src/meta-srv/src/state.rs` | Leader/Follower state machine and transitions |
| `handler` | `src/meta-srv/src/handler/` | Heartbeat handler chain (`HeartbeatHandler`): leader check, region lease, stats, mailbox |
| `service` | `src/meta-srv/src/service/` | gRPC services (`heartbeat`, `procedure`, `cluster`, `store`) and HTTP admin |
| `procedure` | `src/meta-srv/src/procedure/` | Distributed procedures: `region_migration/`, `repartition.rs`, `wal_prune/` |
| `region` | `src/meta-srv/src/region/` | Region supervisor, lease keeper, failover triggers |
| `discovery` | `src/meta-srv/src/discovery/` | Node discovery and lease-backed node info |
| `pubsub` | `src/meta-srv/src/pubsub/` | Heartbeat topic publish/subscribe support |
| `gc` | `src/meta-srv/src/gc/` | Metadata-driven garbage-collection procedures and scheduling |
| `selector` | `src/meta-srv/src/selector/` | Region placement strategies (round-robin / load-based / lease-based) |
| `peer` | `src/meta-srv/src/peer.rs` | Peer allocation through selectors |
| `cluster` | `src/meta-srv/src/cluster.rs` | `MetaPeerClient`: internal RPC with leader fallback |
| `cache_invalidator` | `src/meta-srv/src/cache_invalidator.rs` | Pushes cache-invalidation to frontends/datanodes |
| `key` | `src/meta-srv/src/key/` | Metasrv-side KV key encoding |

## Core flows

- **Heartbeat**: `service/heartbeat.rs` receives datanode/frontend heartbeats and
  runs the handler chain in `handler/`; responses carry mailbox messages (DDL
  results, cache invalidation). Heartbeats rejected by `CheckLeaderHandler` stop
  before node information or datanode/flownode leases are written to `in_memory`;
  the election loop resets `in_memory` before publishing the current term in
  `State`. `Metasrv::leader_since` exposes the same admission time to services
  using the shared store. On the first admitted heartbeat, `OnLeaderStartHandler`
  clears only the leader region registry. Concurrent heartbeats may already
  have renewed other nodes' leases in `in_memory`.
  Datanode statistics collection and flownode remapping share `handler/utils.rs`
  for per-node address persistence. Datanode address
  updates retain the statistics handler's per-node ordering. Address epochs are
  confirmed only after a successful save; cache invalidation remains best effort.
  A changed datanode address invalidates every table on that node (`__dn_table`),
  not only the tables in the current heartbeat.
- **Datanode process fence**: before the handler chain, the leader's heartbeat
  session checks a datanode request's non-zero `node_epoch` against the highest
  one recorded under `__datanode_epoch`, read and raised through the leader
  cache. A lower epoch gets a reply without running the chain; requests that
  carry an epoch take a per-node lock through the check and the chain; epoch 0
  (handshakes, older datanodes) is not checked. A datanode stream registers
  its pusher on its first request that passes, not on the handshake; pushers
  carry the epoch, and a lower one cannot replace a higher one.
- **DDL**: `service/procedure.rs` (`ddl`) is leader-only and hands off to
  `common-meta`'s `DdlManager`, executed via `common-procedure`.
- **Region migration**: `procedure/region_migration/manager.rs` plus per-step
  files; triggered by failover or an explicit command. Single-region submissions
  dispatch source followers through the optional `RegionFollowerMigrationProcedureFactory` trait; without
  a factory they return no procedure. Drain skips followers unless a factory is installed.
  With a factory, it batches both roles and excludes existing peers when choosing destinations.
  The configurator registers the follower recovery loader during construction.
  A source that keeps refusing the downgrade (`write_fence_unconfirmed`) past its lease deadline
  is rolled back, never taken over; a source that is unreachable from the start keeps the
  slow path. `DowngradeLeaderRegion::downgrade_region_with_retry` documents which failed
  attempts count as a refusal. New submissions return `RetryLater` until
  procedure recovery finishes, so recovered migrations reclaim their tracker
  slots first.
- **HTTP drain administration**: `service/admin/datanode.rs` checks the same leader
  predicate as gRPC procedure submission. Drain submissions and restoring scheduling
  wait for procedure recovery and share admission control in `procedure/drain_datanode/manager.rs`; retain both
  the recovered-procedure and concurrent-submission tests when changing this boundary.
- **HTTP admin writes**: drain, mark-schedulable, maintenance, procedure-manager
  pause/resume, recovery and `sequence/table/set-next-id` call `util::ensure_leader`.
  With `GREPTIME_METASRV_LEGACY_RPC_MAINTENANCE=true` (default false),
  the RPC listener also serves the legacy maintenance endpoints
  under `/admin/maintenance` with the same authorization and leader check.
- **Leader election**: via `common-meta`'s election; transitions in `state.rs`.
  Node registration cleanup follows leadership when election is enabled and the
  metasrv lifecycle otherwise. The builder sets role-specific idle limits on
  the shared `NodeExpiryListener`. The region supervisor, WAL prune, region
  flush, and GC tickers, the dropped-table GC of `common-meta`, and any
  `LeadershipChangeNotifierCustomizerRef` plugin listeners also follow
  leadership transitions when election is enabled and the metasrv start/shutdown
  lifecycle when election is disabled.

## Public surface

Clients use the `meta-client` crate (`MetaClient`). On the server side the entry
points are the gRPC services under `src/meta-srv/src/service/` and the HTTP admin
API under `src/meta-srv/src/service/admin/`. When a user provider is configured,
the HTTP admin routes require authentication and the `metasrv.admin` permission.

## When you change X, also touch Y

- **Heartbeat interval / leases**: timing constants live in `common-meta`
  (`distributed_time_constants`); changing them affects lease and failover timing
  in `handler/region_lease_handler.rs` and `region/supervisor.rs`.
- **Procedures**: state must stay persisted in the KV backend and `execute()`
  must be idempotent for crash recovery.
- **Private split** (`procedure/repartition/group/`): only metadata requests are retried. A
  failed request to create, fill or fence a region ends the group, because the source rejects
  writes from its fence until the routes switch or the parent restores it. Cache invalidation
  and the drop of the source after the commit stay best effort.
- **Cache invalidation**: new metadata types need matching invalidation in
  `cache_invalidator.rs` and the heartbeat publish handler.
- **Affinity**: `common-meta/affinity.rs` defines requirements, matching, batch
  resolution, and the query allocation-context provider. The selector factory
  optionally supplies a resolver shared by DDL allocation, failover, and
  automatic datanode drain. DDL configurators can install a query provider
  before procedure loaders are registered. Repartition, failover, and automatic
  drain resolve source requirements before selection. Selectors allow one
  unconstrained retry on candidate shortage when permitted. Failover and
  automatic drain always permit the retry and continue without affinity when
  source requirements are unavailable or their lookup fails. DDL and
  repartition keep their configured policy. Candidate discovery errors follow
  each procedure's error handling. Affinity stays out of persisted state.
- **Selector stats fields**: keep `selector/` implementations in sync with the
  stats they consume.

## Testing

```bash
cargo nextest run -p meta-srv
# mock election / KV backend:
cargo nextest run -p meta-srv --features mock
```

Helpers: `src/meta-srv/src/mocks.rs`, `src/meta-srv/src/test_util.rs`,
`src/meta-srv/src/procedure/test_util.rs`.

## Gotchas

- Most mutating operations are leader-only — guard them (see the leader check in
  `handler/` and `service/procedure.rs`). Non-leaders return "not leader".
- In-memory state is not durable; anything needed after a leader change must be
  persisted to the KV backend. The leader uses a cached KV backend that resets on
  leader change.
- Region lease renewal timing and the supervisor's check interval must be
  coordinated, or a region can appear active on two datanodes.
- Distributed rolling upgrades proceed `metasrv -> datanode -> frontend`: a
  newer `metasrv` must remain compatible with older `datanode`s and `frontend`s
  until they upgrade.

## Maintenance contract

Update this file when you add a procedure, change the heartbeat handler chain,
change leader-only boundaries, or alter the metasrv ↔ common-meta split.
