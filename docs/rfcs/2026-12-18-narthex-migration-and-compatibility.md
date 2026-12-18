---
Feature Name: Narthex Migration and Compatibility
Date: 2026-12-18
Status: Draft for discussion
---

# Summary

Narthex is a second SST format for metric data. Flat remains the default for
new metric physical tables and the two formats are expected to coexist. They
are not interchangeable inside one region: format is fixed at region creation,
and Flat and Narthex use different `__tsid` hashes.

This RFC proposes three things:

1. Route PromQL by whole statement. The engine-wide
   `query.experimental_native_promql` option stays a boolean with default
   `false`; there is no global tri-state. A request value overrides a session
   value. An explicit `true`, or global `true` without an explicit override,
   requests Native PromQL and does not fall back. An explicit `false` rejects
   Narthex targets and preserves the existing legacy limitations for Flat.
   With no request/session override and global `false`, any discovery selector
   routes the whole statement directly to Native, even if all targets are Flat
   or the discovery matches nothing, with no format pre-check; the second
   argument of `info` is not a discovery selector. A pure named statement
   auto-selects Native only when at least one named target involves Narthex.
2. Treat migration as an explicit per-table boundary, not a conversion.
   Existing Flat history stays in its physical table. Same-name migration is a
   future option, not a procedure in this RFC: it requires an isolated
   rehearsal and a reversible switch, and does not direct operators to release
   the old name or delete the source first.
3. Do not assume the metadata endpoints are already complete. Legacy `/series`
   and `/labels` are backed by PromQL evaluation with its grid and selector
   restrictions. The Narthex-only metadata index discovery (#11275) and the
   metadata-only reader (#11276) are separate, unmerged pieces of work; no
   mixed response may be stitched from two APIs. Future work uses one discovery
   logic and result set with each storage owner choosing its reader.

# Concrete operational cases

- A fleet has old schemas on Flat and new schemas on Narthex. A dashboard
  evaluates `sum(rate(flat_metric[5m])) + sum(rate(narthex_metric[5m]))`. The
  answer must combine both inputs (`1 + 2 = 3`) through one whole-statement
  selection, not route each metric separately, omit one side, or fall back
  because only the first metric was inspected.
- A monitoring client queries a metric by name and is upgraded to a release
  that supports Narthex. It should not need to know which physical table backs
  the metric. A client or session that explicitly disables Native PromQL is
  making a control-plane statement; when the target is Narthex, returning an
  empty or partial legacy answer is worse than an error.
- An old remote-write deployment still sends to `flat_metric` while a new
  deployment starts writing Narthex data. Auto-created names can race, and a
  retry of an old request can arrive after a table with the same name was
  recreated. The database must not silently bind those writes to the other
  format.
- Dashboards use `/labels`, `/label/<name>/values`, and `/series` over a schema
  containing both formats. Responses must honor table permissions and must not
  present a Narthex-only index as the whole answer. Existing PromQL grid and
  selector restrictions of the legacy endpoints still apply.
- During an incident, an operator needs to know whether a query used Native
  or legacy, which physical format a table uses, and whether a binary rollback
  would strand Narthex manifest data.

# Baseline and related work

Baseline: `origin/main` at `b7028fe8f77`.

| Area | State at the baseline |
| --- | --- |
| Format selection | `FormatType` is `PrimaryKey`, `Flat`, or `Narthex` ([sst.rs](../../src/mito2/src/sst.rs#L66-L84)). Metric Engine data regions choose `flat` unless `sst_format=narthex` was requested ([options.rs](../../src/metric-engine/src/engine/options.rs#L80-L86)). |
| Format immutability | `ALTER` refuses changing a region to or from Narthex ([handle_alter.rs](../../src/mito2/src/worker/handle_alter.rs#L320-L330)). Copy and manifest remap refuse mixed Parquet/Narthex regions ([handle_copy_region.rs](../../src/mito2/src/worker/handle_copy_region.rs#L233-L241), [remap_manifest.rs](../../src/mito2/src/remap_manifest.rs#L225-L233)). Imported file kinds must match the region format, and series indexes require Narthex ([options.rs](../../src/mito2/src/region/options.rs#L235-L270)). |
| Schema constraints | Narthex accepts exactly one value field; Flat metric physical tables may also carry the native-histogram field. |
| TSID | Flat/PrimaryKey uses FxHash; Narthex uses XXH3-128. Every write path selects the hash from the region's actual SST format ([tsid.rs](../../src/mito-codec/src/tsid.rs#L142-L147), [engine.rs](../../src/metric-engine/src/engine.rs#L777-L790), [batch.rs](../../src/servers-api/src/batcher/logical_table/batch.rs#L213-L226)). |
| Writes | `experimental_narthex=true` on the Prometheus remote-write HTTP path marks the request ([hints.rs](../../src/session/src/hints.rs#L34-L36), [prom_store.rs](../../src/servers/src/http/prom_store.rs#L95-L142)). Auto-create uses Narthex and rejects an existing non-Narthex physical target ([insert.rs](../../src/operator/src/insert.rs#L2550-L2615), [insert.rs](../../src/operator/src/insert.rs#L3447-L3512)); a post-create check covers a concurrent creator. Requests without the flag retain the Flat auto-create path. |
| Queries | `query.experimental_native_promql` is a boolean whose engine default is `false` ([options.rs](../../src/query/src/options.rs#L171-L175), [options.rs](../../src/query/src/options.rs#L214)). A request value overrides a session `SET`, which overrides the engine default ([native.rs](../../src/query/src/promql/planner/native.rs#L105-L138)). The legacy planner is still selected when the option is unset. |
| Native failures | A statement offered to the Native planner that cannot be planned fails with a decline reason; it does not fall back ([native.rs](../../src/query/src/promql/planner/native.rs#L668-L705)). `greptime_query_native_promql_declined_total{reason}` exists in [metrics.rs](../../src/query/src/metrics.rs#L160-L168). |
| Authorization | Discovery scope is set to `Unrestricted` when Native is not requested, or when the permission checker does not use table targets. Otherwise, when Native is requested and the checker uses table targets, discovery lists catalog metric-engine logical tables first and then checks each table target, keeping only allowed metrics in the scope ([instance.rs](../../src/frontend/src/instance.rs#L1905-L1965)). `do_query_parsed` prepares the scope before target permission checks ([instance.rs](../../src/frontend/src/instance.rs#L2042-L2063)). With automatic routing, candidate listing must be followed by authorization before the route decision. |
| Metadata | `/api/v1/metadata` is catalog-backed and is not part of this discussion. `/labels` and `/series` with `match[]` evaluate PromQL over a grid and inherit its selector restrictions. In `/label/<name>/values`, `__name__`, `__field__`, and database labels have dedicated branches; other labels require `match[]` and call `query_label_values` on the parsed selector's metric instead of evaluating a grid query ([prometheus.rs](../../src/servers/src/http/prometheus.rs#L1936-L2111)). Label-constrained metric names and label values scan distinct columns of physical metric tables ([promql.rs](../../src/frontend/src/instance/promql.rs#L64-L140), [promql.rs](../../src/frontend/src/instance/promql.rs#L203-L230), [promql.rs](../../src/frontend/src/instance/promql.rs#L295-L335)). There is no Narthex-only metadata index path in the baseline. |
| Unmerged PRs | #11275 covers Narthex-only metadata index discovery; #11276 introduces the metadata-only reader. Neither is in this baseline, and neither has a Flat version. #11315 (historical commit `83c8ffc`) only rejects legacy PromQL on Narthex-backed tables; it does not select a route. |

# Proposal A: whole-statement automatic Native PromQL

## Effective option and route

The global `query.experimental_native_promql` key remains a boolean with the
existing default of `false`. No global third state and no new configuration
key are introduced. Request and session values override it as today, with the
request taking precedence over the session.

| Effective setting | Statement | Route |
| --- | --- | --- |
| Explicit `true` (request or session), or no explicit override and global `true` | Any, including mixed | Native for the whole statement; no fallback |
| Explicit `false` (request or session) | At least one named or authorized discovery-matched Narthex target | Reject the statement; no legacy partial read |
| Explicit `false` (request or session) | All named and authorized discovery-matched targets Flat | Legacy, unchanged, including existing limitations |
| No request/session override and global `false` | Any discovery selector, even Flat-only or empty match | Native for the whole statement, without a format pre-check |
| No request/session override and global `false` | Pure named statement involving Narthex | Native for the whole statement |
| No request/session override and global `false` | Pure named statement, all Flat | Legacy, unchanged |

"No request/session override" means neither the request nor the session
states a value. The second argument of `info(...)` selects data labels and is
not a discovery selector.

Route selection is per statement, never per selector. A mixed expression uses
one Native plan that reads each metric from its own physical table and combines
the results by metric/label identity. Flat and Narthex series are not joined by
`__tsid`.

## Candidate resolution, authorization, and route decision

1. Parse the statement and classify selectors, including named targets and
   discovery selectors (excluding the second argument of `info`).
2. Catalog metadata lists candidate logical metric tables. Physical bindings
   are resolved after authorization only where the route decision needs them:
   for a pure named statement under automatic routing, or for an explicit
   `false` target check on named or authorized discovery-matched targets. An
   auto-routed discovery statement (no request/session override and global
   `false`) skips this pre-check. Do not read samples or series indexes to
   decide a route.
3. Authorization runs on those candidates before the route is decided or any
   error/output is produced. A denied named target fails with the existing
   permission error; denied discovery candidates are omitted and their format
   or existence is never revealed.
4. For an auto-routed discovery statement, the whole statement is already
   Native and no format or physical-binding pre-check is needed. For explicit
   `false`, resolve `sst_format` from catalog metadata only for authorized
   named or discovery-matched targets and reject with a non-retryable
   `Unsupported` error if any is Narthex; all-Flat targets keep legacy. For a
   pure named statement under automatic routing, resolve `sst_format` only for
   authorized targets, and choose Native if any target is Narthex. If a
   required target's format cannot be resolved, fail closed rather than
   assume Flat.
5. Whenever physical bindings are resolved, including for explicit `false`
   target checks, resolve renamed or recreated physical tables through their
   current binding, not a cached name.

## Failure behavior

- If Native is required (explicit or global `true`, discovery auto-routing, or
  pure named auto-routing with a Narthex target) and the Native compiler
  declines the statement, return a non-retryable `Unsupported` error carrying
  the decline reason. Increment
  `greptime_query_native_promql_declined_total{reason}`. Do not fall back to
  the legacy planner.
- If explicit `false` meets any authorized Narthex target, including a
  discovery match, return a non-retryable `Unsupported` error before scanning
  or returning a partial result.
- If the statement is pure Flat on the legacy route, legacy behavior is
  unchanged, including its existing errors and limitations.
- An `EXPLAIN` of a PromQL statement follows the same resolved route and error
  rules; the resulting plan must reflect the chosen route.

The existing `experimental_narthex` request parameter on Prometheus query
endpoints remains a request-level spelling of the same option. On the
remote-write endpoint it remains a write-format intent, not a query option.

# Flat and Narthex coexistence

This RFC does not change the default write format: a new metric physical table
is Flat unless Narthex is explicitly selected. Migration is per new table,
physical table, schema, or database, and does not rewrite existing data. This
RFC makes no indefinite-support or deprecation commitment for either format.

Format is fixed at region creation and applies to the whole physical metric
table. Consequently:

- A physical table cannot be altered, copied, or remapped to the other format.
- Moving one logical metric out of a shared Flat physical table requires a new
  Narthex physical table (or a new schema/database); there is no per-logical
  conversion inside a shared physical table.
- A Narthex physical table has Narthex schema constraints (one value field);
  schemas that rely on a Flat-only field layout cannot be copied as-is.

## Same-metric history boundary

A logical metric table binds one physical table at a time. There is no
transparent union of old Flat and new Narthex data under one metric name.

1. **New name.** Keep the old Flat logical table and its history under its old
   name, and create the Narthex metric under a new name (on a new Narthex
   physical table). Queries that need both ranges must address both names;
   there is no automatic merge.
2. **Same name.** This is a future option, not a procedure authorized here.
   Any same-name design must first be rehearsed in an isolated environment
   with a reversible switch, and must not instruct operators to release the old
   name or delete the source first. A backup taken before the switch does not
   contain subsequent new writes. Downgrade after switching is not allowed
   unless the rollback path has been validated.

`__tsid` is a format-specific hash: Flat/PrimaryKey uses FxHash and Narthex uses
XXH3-128. A reingested series therefore gets a different `__tsid` even though
its labels are unchanged. Backfills and checks must compare canonical logical
rows (metric table, sorted label names/values, timestamp, value fields), never
TSID values, raw SST bytes, or series-index keys. Narthex series indexes are
rebuilt from Narthex samples; Flat artifacts are never reused.

## Write binding and same-name retries

- A write that asks for Narthex and resolves to an existing Flat physical
  target is rejected. This covers a concurrent creator losing the race after
  preflight; the losing request must not adopt the winner's format.
- Extend the same rule to the legacy auto-create intent: a request that would
  create a Flat physical table and loses a same-name race to a Narthex creator
  is rejected rather than silently writing to the other format. A write to an
  already-existing logical table still resolves that table's immutable format.
- Once a target is resolved, all rows of that request use the region's format
  for TSID and encoding. There is no per-row format switch.
- Retrying an ambiguous write is a new resolution. If the name has been
  rebound to another format, the retry is either rejected by its creation
  intent or, for an already-existing target, can land in the new table. The
  server cannot distinguish an old-client retry from new traffic. A same-name
  cutover must therefore drain old writers and their retry windows, or use a
  new name; no cross-format replay is provided.

# Metadata endpoints and index work

The relevant endpoints are `/labels`, `/label/<name>/values`, and `/series`.
`/api/v1/metadata` is catalog-backed and excluded from this discussion. The
baseline is not assumed to be complete: the legacy `/series` and `/labels`
endpoints evaluate PromQL over a grid and inherit its selector restrictions
when given `match[]`. In `/label/<name>/values`, `__name__`, `__field__`, and
database labels have dedicated branches; other labels require `match[]` and
call `query_label_values` on the parsed selector's metric instead of
evaluating a grid query. The baseline label-constrained paths scan distinct
columns of physical metric tables and are not a complete mixed-format metadata
contract.

The unmerged work is split: #11275 covers Narthex-only metadata index
discovery; #11276 introduces the metadata-only reader. Neither has a Flat
equivalent, and neither is a routing or architecture decision for this RFC.

Future direction:

- Use one discovery logic and one result set for metadata across formats, with
  each table/storage owner choosing its reader by storage.
- Treat a Flat projected `DISTINCT` scan and the legacy path as alternatives
  whose cost must be measured; do not assume one is cheaper.
- The Narthex metadata reader must not read samples.
- Never assemble one response from two APIs or stitch Narthex-only index
  results with a legacy scan; no partial Narthex-only answer is acceptable.
- Do not treat experiments or unmerged PR benchmarks as decisions.

Until a unified source is designed and verified, metadata endpoints keep their
baseline behavior and auto PromQL routing does not change metadata routing.
Known legacy grid and selector limitations remain visible, and a Narthex-only
index is not presented as the whole answer.

# Operations, upgrade, rollback, and validation

## Observability

- Inspect a physical metric table's persisted `sst_format` through its table
  options (for example `SHOW CREATE TABLE <physical_table>`) and region
  metadata; logical-to-physical binding is visible in catalog metadata.
- Use the resolved plan/`EXPLAIN` to see whether a statement took Native or
  legacy, and keep `greptime_query_native_promql_declined_total{reason}` for
  refused Native statements.
- Add only low-cardinality route telemetry if needed: route (`legacy`/`native`)
  and reason (`explicit_true`, `explicit_false`, `global_true`, `discovery`,
  `named_flat`, `named_narthex`, `permission`), plus a counter or log for write
  format conflicts. Do not label metrics with table names or user labels.
- Track metadata request latency and scanned bytes by format separately so the
  mixed-schema cost is visible before attempting an optimization.

## Rolling upgrade and rollback boundaries

Use the repository's required order: **metasrv -> datanode -> frontend**.

1. Upgrade all metasrv nodes first so catalog/region metadata can be managed by
   a Narthex-aware control plane.
2. Upgrade all datanode nodes next. Every datanode must understand Narthex
   manifests, samples, series indexes, TSID selection, compaction, and GC
   before any Narthex region is created or written. Do not expose Narthex
   tables to an old datanode.
3. Upgrade frontends last. They may rely on the new metasrv and datanodes.
   Auto route selection is safe only after all frontends are upgraded; a
   mixed-version frontend window can still send a request that did not state
   the explicit option to an older frontend, which does not implement the auto
   route. Do not route requests to an old frontend by relying on an explicit
   request option during that window. Until all frontends are upgraded, do
   not create or write Narthex tables; reads of existing Narthex data go only
   to upgraded frontends that support them.

Do not create or write Narthex tables, or enable auto routing, before the
upgrade is complete. The existing `tests/compatibility/manifest/narthex/`
fixtures cover descriptor compatibility; if implementation changes any
persisted Narthex descriptor, add or update a compatibility case per the
compatibility guide.

Rollback boundaries:

- This RFC adds routing and write-check behavior, not a new persisted format.
  Rolling a frontend back to the baseline restores opt-in-only routing; clients
  that need Narthex then must send the explicit Native option. #11315
  (historical commit `83c8ffc`) only rejects legacy queries and is not part of
  this proposal.
- Downgrading a datanode or metasrv after a Narthex region exists is not
  allowed unless the rollback path has been validated. A pre-migration backup
  does not contain new Narthex writes, and a partial downgrade can strand
  manifests and object files.
- Never roll back one layer while a backfill or same-name cutover is in
  progress; restore the catalog and object-store backup consistently.

## Backup and data validation

- Before a migration, back up catalog metadata (logical/physical bindings,
  schema, retention/TTL, table options) and the old data, and verify the backup
  can be restored to an isolated target. Keep the old Flat table and backup
  until acceptance passes. A backup taken before cutover does not include new
  writes made afterward.
- After backfill or cutover, compare per-table row counts, min/max timestamps,
  and sorted canonical rows including all label names/values and value fields
  for each relevant range. Exclude `__tsid` from comparison because the hash
  changes with format.
- Run representative PromQL queries (including aggregations, label matching,
  native histograms where applicable, and both single-format and mixed
  statements after cutover) against expected results. Check that no series is
  missing at the cutover boundary and that no duplicate timestamps were
  introduced by an overlapping backfill.
- Verify retention/TTL still describes the intended window; migration must not
  let old history expire in the source before it is backed up.

# Acceptance matrix

| Case | Input | Expected |
| --- | --- | --- |
| Flat default | No override, global `false`, pure named Flat targets | Legacy plan and unchanged result |
| Discovery auto Flat | No override, global `false`, discovery selector over Flat or empty match | Native plan for the whole statement without format pre-check |
| Named Narthex auto | No override, global `false`, pure named target includes Narthex | Native plan for the whole statement |
| Mixed statement | `flat_metric + narthex_metric` with values 1 and 2 | One Native plan returns 3; both physical tables read |
| Explicit opt-out | Request or session `false`; any named target or authorized discovery match resolves to Narthex | Non-retryable `Unsupported`, no scan and no legacy partial answer |
| Explicit opt-out, Flat | Request or session `false`; all named targets and authorized discovery matches are Flat | Legacy plan, unchanged, with existing limitations |
| Explicit on | Request/session `true`, or global `true` without override | Native; an unsupported expression returns its decline reason, no fallback |
| Permission | Named Narthex metric the caller cannot read | `PermissionDenied` before output; no format or existence leak |
| Discovery permission | Discovery selector matches denied Narthex and authorized Flat | Only authorized Flat metrics discovered; denied absent; Native whole statement |
| Discovery mixed | Discovery selector matches authorized Flat and Narthex metrics | Native plan includes every authorized metric |
| Info second argument | `info(flat_metric, {job="x"})` with no override, global `false` | `info` label selector does not trigger discovery auto-Native; pure Flat stays Legacy |
| Write intent | Narthex write resolves to existing Flat target | Rejected; no rows written |
| Write race | Narthex and legacy auto-create the same name concurrently | One creator wins; the conflicting loser is rejected, not redirected |
| Format mutation | `ALTER` or copy/remap an existing Flat region to Narthex | Rejected; no in-place conversion |
| Same-name retry | Old retry arrives after a same-name cutover | No automatic cross-format replay; cutover procedure drains retries or uses a new name |
| History | Flat history backfilled into a same-name Narthex table | Canonical rows and ranges match; `__tsid` differs and is not compared |
| Metadata mixed | `/labels`, `/label/<name>/values`, `/series` over mixed schema | Baseline behavior and limits unchanged; no Narthex-only partial response |
| Upgrade | Mixed-version cluster during rollout | Order metasrv -> datanode -> frontend; no Narthex creation/writes until all datanodes and frontends are ready; never route to an old frontend by relying on a request option; existing Narthex reads only to upgraded frontends |
| Rollback | Downgrade after Narthex data exists | Not allowed unless the rollback path is validated; a pre-migration backup lacks new writes |
| Backup | Restore old/new data and compare canonical output | Counts, tags, timestamps, and values match; TTL/schema preserved |

# Open items

- Design the unified metadata discovery logic and result set, including each
  storage owner's reader choice, and measure the Flat projected `DISTINCT`
  versus legacy cost. Keep #11275 discovery and #11276 metadata-only reader
  separate; do not treat experiments as decisions.
- Decide the exact non-retryable error code and message for explicit `false` on
  a Narthex target (this RFC proposes `Unsupported`); keep the existing
  permission behavior unchanged.
- Confirm the symmetric post-create rejection for a legacy Flat auto-create
  losing a race to a Narthex creator, and document whether a no-flag write to
  an already-existing Narthex logical table is supported or rejected.
- Decide whether rollback tooling should provide an assisted backup/restore
  path before any datanode/metasrv downgrade; downgrade remains disallowed
  until validated.

# Non-goals

- In-place conversion or rewriting of existing Flat regions/SSTs to Narthex.
- Automatic dual-write, automatic historical backfill, or background migration.
- Transparently merging one metric's history across two physical tables or two
  formats.
- Making Flat and Narthex TSIDs equal, or using TSID as a cross-format key.
- Changing the default new-table format from Flat to Narthex, deprecating
  Flat, or promising indefinite support in this RFC.
- A global tri-state configuration option.
- Same-name migration procedures, or releasing the old name and deleting the
  source first.
- Two-API metadata stitching, partial metadata results, or relying on unmerged
  PRs #11275/#11276/#11315 as baseline capabilities.
- Implementing the metadata index work or PR #11315's legacy-query rejection
  in this proposal.
