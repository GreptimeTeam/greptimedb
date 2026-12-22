---
Feature Name: Narthex Migration and Compatibility
Date: 2026-12-18
Status: Draft for discussion
---

# Summary

Narthex is a second SST format for metric data. Flat remains the default for
new metric physical tables and the two formats coexist. They are not
interchangeable inside one region: format is fixed at region creation, and Flat
and Narthex use different `__tsid` hashes.

Narthex is experimental. This RFC does not promise cross-version
compatibility, downgrade support, or transparent migration. Existing
experimental Narthex users and Flat operators opting new tables into Narthex
still need an actionable experience: identify current formats and deployed
versions, keep a restorable backup, rehearse in isolation, validate
representative queries and metadata, and stop or roll back without losing
post-cutover writes.

This RFC proposes three things:

1. Route PromQL by whole statement. The engine-wide
   `query.experimental_native_promql` option stays a boolean with default
   `false`; request overrides session, which overrides the engine default. An
   explicit `true` (or global `true` with no override) requests Native and does
   not fall back. An explicit `false` rejects Narthex targets and preserves the
   existing legacy limitations for Flat. With no request/session override and
   global `false`, a non-bare discovery statement goes directly to Native with
   no format pre-check; an HTTP bare discovery selector expands per discovered metric and
   returns an empty result early when no metric matches. A named statement
   selects Native only when a resolved backing table is Narthex. The second
   argument of `info(...)` is not a discovery selector.
2. Treat migration as an explicit per-table boundary, not a conversion.
   Existing Flat history stays in its physical table. Same-name migration is a
   future option, not a procedure in this RFC: it requires an isolated
   rehearsal and a reversible switch, and does not direct operators to release
   the old name or delete the source first.
3. Do not assume the metadata endpoints form a unified mixed-format contract.
   Merged #11275 provides a Narthex-only metadata path when the effective
   Native option is enabled; it excludes Flat. After that baseline, #11276
   added an index-only reader for Narthex, still excluding
   Flat; #11315 remains proposed for automatic query routing. No mixed
   response may be stitched from two APIs. Future work uses one discovery
   logic and result set with each storage owner choosing its reader.

# Operator scope and concrete cases

- **Existing experimental Narthex users** already have physical tables using
  `sst_format = 'narthex'` (or data written with `experimental_narthex=true`).
  Do not assume an upgrade or binary rollback is compatible. Record formats
  and versions, keep samples and `.series` indexes together, prove a restore,
  pause or buffer new writes, keep the last known-good deployment and source,
  account for queued retries and deltas before resume, and never send existing
  Narthex data to an older incompatible reader.
- **Flat opt-in users** keep Flat by default and opt in per new physical
  table, logical metric, schema, or database. Keep the old Flat table and
  history; stopping before traffic moves leaves queries and writes on Flat.

Examples:

- A fleet has old schemas on Flat and new schemas on Narthex. A dashboard
  evaluates `sum(rate(flat_metric[5m])) + sum(rate(narthex_metric[5m]))`. The
  answer must combine both inputs (`1 + 2 = 3`) through one whole-statement
  selection, not route each metric separately, omit one side, or fall back
  because only the first metric was inspected.
- A named metric query is upgraded to a release that supports Narthex. The
  client should not need to know the physical backing table. Explicitly
  disabling Native PromQL is a control-plane choice; for a Narthex target, an
  empty or partial legacy answer is worse than an error.
- An old remote-write deployment still sends to `flat_metric` while a new
  deployment starts writing Narthex data. Auto-created names can race, and a
  retry of an old request can arrive after a same-name table was recreated.
  The database must not silently bind a Narthex-intent write to a Flat target
  or a legacy auto-create to a Narthex target.
- Dashboards use `/labels`, `/label/<name>/values`, and `/series` over a mixed
  schema. With the effective Native option ON, #11275 returns Narthex-only
  metadata and omits Flat; with it OFF, legacy endpoints keep their PromQL
  grid and selector limits. Validate autocomplete separately from queries:
  missing Flat autocomplete entries are expected on the Narthex path and are
  not proof of missing query data.
- During an incident, an operator needs to know whether a query took Native
  or legacy, which physical format a table uses, whether a restore is
  available, and which post-cutover writes a rollback would lose.

# Baseline and related work

Baseline: `origin/main` at `14b050f00e4` (merged #11275; includes #11441 at
`d50e371199a`).

| Area | State at the baseline |
| --- | --- |
| Format and mutation | `FormatType` is `PrimaryKey`, `Flat`, or `Narthex` ([sst.rs](../../src/mito2/src/sst.rs#L66-L84)). Metric Engine data regions choose `flat` unless `sst_format=narthex` is requested ([options.rs](../../src/metric-engine/src/engine/options.rs#L80-L86)). `ALTER` refuses changing a region to or from Narthex ([handle_alter.rs](../../src/mito2/src/worker/handle_alter.rs#L322-L330)); copy and manifest remap refuse mixed Parquet/Narthex regions ([handle_copy_region.rs](../../src/mito2/src/worker/handle_copy_region.rs#L233-L241), [remap_manifest.rs](../../src/mito2/src/remap_manifest.rs#L284-L291)). Imported files must match the region format; series indexes require Narthex; Narthex accepts one value field ([options.rs](../../src/mito2/src/region/options.rs#L235-L270)). |
| TSID | Flat/PrimaryKey uses FxHash; Narthex uses XXH3-128. Every write path selects the hash from the region's actual SST format or catalog physical options ([tsid.rs](../../src/mito-codec/src/tsid.rs#L142-L148), [engine.rs](../../src/metric-engine/src/engine.rs#L788-L796), [batch.rs](../../src/servers-api/src/batcher/logical_table/batch.rs#L214-L226)). |
| Writes | `experimental_narthex=true` on the Prometheus remote-write HTTP path marks the request ([hints.rs](../../src/session/src/hints.rs#L33-L36), [prom_store.rs](../../src/servers/src/http/prom_store.rs#L100-L102)). Auto-create uses Narthex and rejects an existing non-Narthex physical target ([insert.rs](../../src/operator/src/insert.rs#L2550-L2615), [insert.rs](../../src/operator/src/insert.rs#L3447-L3512)); a post-create check covers a concurrent creator ([insert.rs](../../src/operator/src/insert.rs#L1116-L1121)). Requests without the flag retain the Flat auto-create path, and writes to an already-bound logical table use its catalog format. A symmetric no-flag race rejection is not implemented in this baseline. |
| Queries and failures | `query.experimental_native_promql` is a boolean defaulting to `false`; request overrides session `SET` over engine default ([options.rs](../../src/query/src/options.rs#L170-L176), [options.rs](../../src/query/src/options.rs#L215), [native.rs](../../src/query/src/promql/planner/native.rs#L105-L138)). The legacy planner is selected when the option is unset; automatic routing is unmerged #11315. A Native planner decline fails with its reason and does not fall back ([native.rs](../../src/query/src/promql/planner/native.rs#L650-L667)); `greptime_query_native_promql_declined_total{reason}` exists ([metrics.rs](../../src/query/src/metrics.rs#L160-L168)). |
| Authorization | Discovery scope is `Unrestricted` when Native is not requested, or when the checker does not use table targets. Otherwise it lists catalog metric-engine logical tables and checks each table target, keeping allowed metrics ([instance.rs](../../src/frontend/src/instance.rs#L1884-L1968)). `do_query_parsed` prepares scope before target permission checks ([instance.rs](../../src/frontend/src/instance.rs#L2027-L2063)). Unmerged #11315 prepares scope for automatic discovery unless the option is explicitly `false`. |
| Narthex storage and index (#11441) | Samples and `.series` indexes are paired. Scans discover persisted series only from indexes whose time bounds overlap assigned sample SSTs: an absent index hides persisted series, and an unreadable index fails the scan. Keep indexes with samples on copy or restore ([mito-samples.md](../../docs/formats/mito-samples.md#L88-L91), [mito-series.md](../../docs/formats/mito-series.md#L22-L39)). Older binaries reject newer Narthex layout names. Collision and out-of-order counters exist ([promql metrics](../../src/promql/src/metrics.rs#L19-L24), [mito metrics](../../src/mito2/src/metrics.rs#L528-L534)). Narthex sample compaction cannot reapply partition rules requiring ordinary labels (tag-only or mixed tag/time): it can fail with a missing partition tag and delay index TTL. Post-baseline merged #11466 rejects explicit `PARTITION ON COLUMNS` when SQL creates a Narthex physical table, publishes the metric-engine identity columns and their index options before the first logical table is created so an early repartition preserves them, and restricts repartition target columns to `(__table_id)` or `(__table_id, __tsid)` even for `append_mode`; existing tables are not converted. |
| Metadata | `/api/v1/metadata` is catalog-backed and out of scope. Merged #11275: effective Native option ON (URL/form `experimental_narthex`, session `SET`, or engine default `true`) switches `/labels`, `/label/<name>/values`, and `/series` to Narthex-only metadata scans, excluding Flat, checking schema/table permissions, and handling special labels via dedicated branches ([prometheus.rs](../../src/servers/src/http/prometheus.rs#L928-L945), [prometheus.rs](../../src/servers/src/http/prometheus.rs#L2004-L2022), [prometheus.rs](../../src/servers/src/http/prometheus.rs#L2877-L2896), [promql.rs](../../src/frontend/src/instance/promql.rs#L160-L174)). OFF keeps legacy PromQL grid/selector behavior. A hints-only header does not enable it. ON scans can still read samples; there is no metadata-only `.series` reader in this baseline. Post-baseline merged #11276 at `fc044a11dd0` adds a metadata-only reader for Narthex native metadata scans only: it reads raw memtable keys or encoded in-memory series indexes alongside live `.series` blocks, without opening `.samples` for marked reads. Time filtering returns an approximate index-window superset; missing or unreadable required metadata errors without partial results or a sample retry. It adds no Flat discovery and is not the unified metadata contract. |

Unmerged work at this baseline:

- **#11315** (open, unmerged, not baseline) implements automatic query routing.
  With no request/session option stated and global `false`, a non-bare discovery
  statement goes to Native without enumerating formats; a named statement
  selects Native if any resolved backing table is Narthex (renamed routes
  included, `info` base and aggregate parameters counted, `info` label selector
  excluded). Resolving a missing named table is exempt from route errors
  (`TableNotFound` leaves a normal legacy missing-metric answer). A bare
  discovery selector uses the HTTP per-metric expansion path; if it enumerates
  no metric names, the handler returns empty before planning (short-circuit).
  Explicit/session `false` keeps the legacy route, rejects resolved Narthex
  targets with `Unsupported`, and legacy discovery checks static and discovered
  targets before the 1024-name expansion cap. Automatic PromQL routing does not
  enable #11275's option-controlled Narthex metadata.

# Proposal A: whole-statement automatic Native PromQL

## Effective option and route

The global `query.experimental_native_promql` key remains a boolean defaulting
to `false`. No global third state or new configuration key is introduced.
Request and session values override it as today, request taking precedence.
The table reflects the proposal and current unmerged #11315 behavior; #11315 is
not baseline.

| Effective setting | Statement | Route |
| --- | --- | --- |
| Explicit `true` (request or session), or no override and global `true` | HTTP except bare discovery, or any TQL statement, including mixed | Native for the whole statement; no fallback |
| Explicit `true` (request or session), or no override and global `true` | HTTP bare vector/matrix discovery selector | Expanded per discovered metric: matches run as separate Native queries; no match returns empty before planning; not one plan |
| Explicit `false` (request or session) | At least one named or authorized discovery-resolved Narthex target | Reject with non-retryable `Unsupported`; no legacy partial read |
| Explicit `false` (request or session) | All named and authorized discovery-matched targets Flat | Legacy, unchanged, including existing limitations |
| No request/session override and global `false` | Non-bare discovery expression, including one matching nothing | Native for the whole statement, without a format pre-check |
| No request/session override and global `false` | HTTP bare vector/matrix discovery selector | Expanded per discovered metric: matches use each named route (Narthex Native, Flat Legacy); no match returns empty before planning; not one plan |
| No request/session override and global `false` | Named statement with any resolved backing table Narthex | Native for the whole statement |
| No request/session override and global `false` | Named statement all Flat, or missing table | Legacy unchanged; a missing metric stays empty |

Route notes:

- Route selection for non-bare statements and TQL is per statement, never per
  selector. A mixed non-bare expression uses one Native plan reading each
  physical table and combines results by metric/label identity, not by
  `__tsid`. Exception: HTTP bare vector/matrix discovery selectors are expanded per
  discovered metric by the HTTP handler in both enabled Native and automatic
  modes, as in the table; do not promise one whole-statement or physical plan
  for a bare selector. TQL follows the planner route and does not use the HTTP
  bare-selector split.
- Check operation permission and statically named targets before protected
  output or route errors. Discovery lists candidate logical metric tables
  first and then filters them by authorization: denied discovery candidates
  are omitted and their format or existence is never revealed; a denied named
  target fails with the permission error. Resolve current physical bindings
  through the table route or scan binding after a rename or recreation; exempt
  `TableNotFound` from route lookup errors. Do not read samples or series
  indexes to decide a route.
- For explicit `false`, legacy discovery authorizes static and discovered
  targets together and checks Narthex backing before the 1024-name expansion
  limit; return the first error without partial data. An empty discovery
  returns empty without scanning.

## Failure behavior

- If Native is required and the Native compiler declines the statement, return
  a non-retryable `Unsupported` error with the decline reason and increment
  `greptime_query_native_promql_declined_total{reason}`. Do not fall back.
- If explicit `false` meets any authorized Narthex target, including a
  discovery match, return a non-retryable `Unsupported` error before scanning
  or returning a partial result. Unmerged #11315 uses the existing
  `Legacy PromQL cannot query Narthex-backed table ...` message; keep the
  existing permission behavior unchanged.
- A pure Flat statement on the legacy route keeps its existing behavior,
  errors, and limitations. An `EXPLAIN` follows the same resolved route and
  error rules; its plan must reflect the chosen route.
- The existing `experimental_narthex` request parameter on Prometheus query
  endpoints remains a request-level spelling of the same option. On the
  remote-write endpoint it remains a write-format intent, not a query option.

# Flat and Narthex coexistence

This RFC does not change the default write format: a new metric physical table
is Flat unless Narthex is explicitly selected. Migration is per new table,
physical table, schema, or database, and does not rewrite existing data. This
RFC makes no indefinite-support or deprecation commitment for either format.

Format is fixed at region creation and applies to the whole physical metric
table. Consequently a physical table cannot be altered, copied, or remapped to
the other format; moving one logical metric out of a shared Flat physical
table requires a new Narthex physical table (or new schema/database); and a
Narthex physical table's one-value-field schema cannot copy schemas relying on
Flat-only fields. Narthex labels live in its series index, not in sample SST
keys: preserve indexes with samples and never reuse Flat artifacts or legacy
sample keys to recover labels.

## Same-metric history boundary

A logical metric table binds one physical table at a time; there is no
transparent union of old Flat and new Narthex data under one metric name.

1. **New name.** Keep the old Flat logical table and history under its old
   name, and create the Narthex metric under a new name (on a new Narthex
   physical table). Queries needing both ranges address both names; there is
   no automatic merge.
2. **Same name.** This is a future option, not a procedure authorized here.
   Any same-name design must first be rehearsed in an isolated environment
   with a reversible switch, and must not instruct operators to release the
   old name or delete the source first. A pre-switch backup lacks later writes.
   Downgrade after switching is not allowed unless the rollback path is
   validated.

`__tsid` is format-specific: Flat/PrimaryKey uses FxHash and Narthex uses
XXH3-128. A reingested series gets a different `__tsid` even with unchanged
labels. Backfills and checks compare canonical logical rows (metric table,
sorted label names/values, timestamp, value fields), never TSID values, raw SST
bytes, or series-index keys. Narthex series indexes are rebuilt from Narthex
samples; Flat artifacts are never reused.

## Write binding and same-name retries

- A Narthex-intent write resolving to an existing Flat physical target is
  rejected, including a concurrent creator losing the race after preflight.
- A request without the Narthex intent retains the Flat auto-create path; a
  write to an already-existing logical table resolves that table's immutable
  format. Symmetric no-flag rejection when a Flat auto-create loses a race to
  a Narthex creator is not implemented in the baseline (open item).
- Once a target is resolved, all rows of that request use the region's format
  for TSID and encoding; there is no per-row format switch.
- Retrying an ambiguous write is a new resolution. If the name was rebound,
  the retry is rejected by its creation intent or can land in the new table
  for an existing target. The server cannot distinguish an old-client retry
  from new traffic. A same-name cutover must drain old writers and retry
  windows, or use a new name; no cross-format replay is provided.

# Metadata endpoints and index work

The relevant endpoints are `/labels`, `/label/<name>/values`, and `/series`;
`/api/v1/metadata` is catalog-backed and excluded. At baseline `14b050f00e4`,
merged #11275 switches these endpoints to a Narthex-only metadata path when
the effective Native option is ON for the request (see the baseline row for
its exact scope: Narthex-only, Flat excluded, permissions enforced, no PromQL
evaluation, hints-only header ignored). With the option OFF, legacy `/labels`
and `/series` evaluate PromQL over a grid with its selector restrictions; in
`/label/<name>/values`, `__name__`, `__field__`, and database labels have
dedicated branches and other labels require `match[]` and scan label values.

Operator consequence: on a mixed schema with the Native option ON, `/labels`,
`/label/<name>/values`, and `/series` omit Flat metrics by design. That is a
Narthex-only metadata answer, not a unified mixed answer and not evidence that
Flat data or queries are missing. Do not stitch the legacy and Narthex APIs to
manufacture one response.

Merged #11276 changes only the Narthex metadata
read path: for marked metadata reads it reads live `.series` index blocks and
memtable keys without opening `.samples`, returns approximate index-window time
bounds, and errors without a partial result or sample retry when required
metadata is unavailable. It adds no Flat discovery and does not change legacy
handlers.

Future direction:

- Use one discovery logic and one result set across formats, with each
  table/storage owner choosing its reader by storage; measure Flat projected
  `DISTINCT` versus legacy cost rather than assuming one is cheaper.
- Keep the Narthex metadata reader sample-free; never stitch two APIs or
  present Narthex-only index results as the whole mixed answer. Measure costs
  before choosing a reader; unmerged experiments and benchmarks are inputs,
  not decisions.

# Operations: preflight, backup, validation, stop and rollback

## Preflight

- Record current formats and versions:
  - Inspect each physical metric table's persisted `sst_format` through table
    options (for example `SHOW CREATE TABLE <physical_table>`) and region
    metadata; verify logical-to-physical bindings in catalog metadata,
    including renamed or recreated physical tables.
  - Record deployed metasrv, datanode, and frontend versions, plus effective
    Native option settings (global `query.experimental_native_promql`, session
    `SET`, request `experimental_narthex`). Confirm every datanode and
    frontend understands Narthex before any Narthex create or write. No
    compatibility guarantee applies: older binaries reject newer Narthex
    layout names, and compatibility fixtures are forward-reader evidence, not
    downgrade proof.
  - Record schema, retention/TTL, and partition rules. Narthex accepts one
    value field and cannot reapply partition rules requiring ordinary labels
    during sample compaction (tag-only or mixed tag/time rules can fail with a
    missing partition tag and delay index TTL). Merged #11466 makes SQL
    `CREATE TABLE` reject explicit partition columns on Narthex physical tables
    and accepts only `(__table_id)` or `(__table_id, __tsid)` as repartition
    targets (including `append_mode`); existing legacy tables with other
    partition rules are not converted. Do not migrate such a schema to Narthex
    in place. A Narthex physical table without explicit partition columns is
    not necessarily unpartitioned: merged #11451 adds the CREATE-only
    `metric_table_partitions='N'` option, which hashes `__table_id` into N
    ranges; #11466 restricts explicit partition columns and repartition
    targets, not that option.
  - For existing Narthex tables, check that samples and `.series` indexes are
    paired and readable: an absent index hides persisted series, and an
    unreadable index fails scans. Record this in the backup/restore plan.

## Backup and isolated rehearsal

- Back up catalog metadata (logical/physical bindings, schema, retention/TTL,
  table options) and old data; for Narthex include samples and `.series`
  indexes together. Verify the backup restores to an isolated target and check
  canonical output. Keep the old Flat table and backup until acceptance
  passes. A pre-cutover backup does not contain later writes.
- Rehearse the intended migration path (new name, schema, database, or new
  Narthex table) on a restored isolated deployment with the same versions.
  Same-name migration remains a future option: rehearse only an isolated
  switch with a reversible step; do not turn it into an in-place recipe or
  delete/rename-away the source or release its name.

## Validation

- Compare per-table row counts, min/max timestamps, and sorted canonical rows
  including all label names/values and value fields. Exclude `__tsid` from
  comparison because the hash changes with format.
- Run representative PromQL queries (aggregations, label matching, native
  histograms where applicable, `info`, and single-format and mixed statements
  after cutover) against expected results. Check for missing series at the
  cutover boundary and duplicate timestamps from overlapping backfill.
- Validate autocomplete separately from queries: exercise `/labels`,
  `/label/<name>/values`, and `/series` alongside PromQL queries. When the
  Native metadata option is ON, confirm missing Flat autocomplete entries are
  expected and Flat queries still return expected data through the appropriate
  route. Do not treat autocomplete omission as data loss.
- Verify readable series indexes and sample pairing, retention/TTL behavior,
  and the intended partition rule. Watch
  `greptime_promql_narthex_tsid_collision_samples_dropped_total` and
  `greptime_mito_narthex_out_of_order_samples_skipped_total` if the workload can
  trigger them.

## Stop, rollback, and post-cutover writes

- **Stop before cutover or rollback:** if validation, rehearsal, or upgrade
  checks fail, stop before moving traffic. A Flat opt-in keeps traffic and
  writes on the old Flat table. An existing experimental Narthex source pauses
  or buffers new writes and keeps the last known-good deployment and source.
  Preserve source, samples/indexes, and backup. Account for queued retries,
  buffered writes, and deltas before resuming; never send existing Narthex
  data to an older incompatible reader. Nothing requires converting or
  deleting the source.
- **After cutover writes occur:** preserve post-cutover writes before any
  restore, rollback, or cleanup. Keep or back up Narthex samples and `.series`
  indexes, account for queued retries and deltas, and reconcile new writes
  separately; never restore a pre-cutover backup over new writes.
- **Rollback boundary:** this RFC provides no validated downgrade path.
  Downgrading datanode or metasrv after a Narthex region exists is not allowed
  unless the rollback path is validated; a partial downgrade can strand
  manifests and object files. Never roll back one layer mid-backfill or
  mid-cutover; restore catalog and object store consistently.
- **Rolling upgrade:** use **metasrv -> datanode -> frontend** in that order.
  Do not create or write Narthex tables, or rely on automatic routing, until
  every datanode and frontend is ready. There is no separate auto-route enable
  switch: a mixed frontend window affects unstated traffic immediately, so do
  not route to an old frontend relying on a request option; send reads of
  existing Narthex data only to upgraded frontends, and never send existing
  Narthex data to an older incompatible reader.

## Observability

- Inspect physical table `sst_format` and catalog logical-to-physical binding
  as above. Use the resolved plan or `EXPLAIN` to see whether a statement took
  Native or legacy, `greptime_query_native_promql_declined_total{reason}` for
  refused Native statements, and the Narthex collision and out-of-order
  counters named above for ingestion checks. No new route flags or telemetry
  names are specified here; future route telemetry, if added, must stay
  low-cardinality and avoid table names and user labels.

# Acceptance matrix

| Case | Input | Expected |
| --- | --- | --- |
| Flat default | No override, global `false`, pure named Flat targets | Legacy plan and unchanged result |
| Discovery auto Flat | No override, global `false`, non-bare discovery over Flat or empty match | Native plan for the whole statement without format pre-check |
| HTTP bare discovery | HTTP bare discovery selector with Flat and Narthex matches, or no match, under Native enabled or automatic mode | Per-metric HTTP expansion: enabled runs separate Native queries, automatic uses each named route; no match returns empty before planning; not one physical plan; TQL uses the planner whole-statement route instead |
| Bare discovery empty | No override or explicit/global `true`, HTTP bare discovery matching no metric names | Empty result before planning; no route lookup or format pre-check |
| Named Narthex auto | No override, global `false`, named target includes a resolved Narthex backing table | Native plan for the whole statement |
| Named missing | No override, global `false`, missing named target | `TableNotFound` exempted from route lookup; normal legacy empty result |
| Mixed statement | `flat_metric + narthex_metric` with values 1 and 2 | One Native plan returns 3; both physical tables read |
| Explicit opt-out | Request or session `false`; any named or authorized discovery match resolves to Narthex | Non-retryable `Unsupported`, no data scan and no legacy partial answer |
| Explicit opt-out, Flat | Request or session `false`; all named and discovery-matched targets Flat | Legacy plan unchanged, with existing limitations |
| Explicit on | Request/session `true`, or global `true` without override | Native; unsupported expression returns decline reason, no fallback |
| Permission | Named Narthex metric the caller cannot read | `PermissionDenied` before output; no format or existence leak |
| Discovery permission | Discovery selector matches denied Narthex and authorized Flat | Only authorized targets discovered; denied absent; non-bare discovery Native whole statement |
| Discovery mixed | Non-bare discovery selector matches authorized Flat and Narthex | Native plan includes every authorized metric |
| Info second argument | `info(flat_metric, {job="x"})` with no override, global `false` | `info` label selector is not discovery; base target counted; pure Flat stays Legacy |
| Write intent | Narthex write resolves to existing Flat target | Rejected; no rows written |
| Write race | Narthex and legacy auto-create same name concurrently | Narthex-intent loser rejected if target is Flat; symmetric no-flag rejection not baseline |
| Format mutation | `ALTER` or copy/remap existing Flat region to Narthex | Rejected; no in-place conversion |
| Same-name retry | Old retry arrives after a same-name cutover | No automatic cross-format replay; drain retries or use new name |
| History | Flat history backfilled into same-name Narthex table | Canonical rows/ranges match; `__tsid` differs and is not compared |
| Metadata native ON | `/labels`, `/label/<name>/values`, `/series` over mixed schema, effective Native option ON | Narthex-only result; Flat omitted; permissions honored; no two-API stitching |
| Metadata autocomplete vs queries | Native ON mixed schema; compare `/labels`, `/series`, values with Flat queries | Flat autocomplete absent as expected; Flat queries still return expected data; not data loss |
| Index restore | Restore Narthex samples without matching `.series` indexes, or unreadable index | Missing index hides persisted series; unreadable index fails scan; restore both together |
| Partition preflight | Narthex table using ordinary-label tag-only or mixed tag/time partition rule | Existing legacy layout not migrated; compaction can fail with missing partition tag; cannot be recreated by SQL with explicit partition columns; repartition targets limited to `(__table_id)` or `(__table_id, __tsid)` |
| Upgrade | Mixed-version cluster during rollout | Order metasrv -> datanode -> frontend; no Narthex creation/writes until all datanodes/frontends ready; mixed frontend window affects unstated traffic immediately; existing Narthex reads only to upgraded frontends; never send existing Narthex to older incompatible reader |
| Stop and rollback | Validation fails before cutover, existing Narthex upgrade/rollback, or writes occur after cutover | Before moving traffic stop, preserve source/backup; Flat opt-in keeps old Flat; existing Narthex pauses/buffers writes, keeps last known-good deployment/source, accounts for queued retries/deltas before resume, never sends Narthex to older reader; after cutover preserve new writes/indexes before restore; no validated downgrade; pre-cutover backup lacks new writes |
| Backup | Restore old/new data and compare canonical output | Counts, tags, timestamps, values match; TTL/schema preserved; index/sample pairing verified |

# Open items

- Design unified metadata discovery across Flat and Narthex, including each
  storage owner's reader choice, and measure Flat projected `DISTINCT` versus
  legacy cost. #11275 and #11276 are
  Narthex-only metadata paths, still excluding Flat; reconcile #11315's
  automatic query routing with #11275's option-controlled Narthex metadata
  path, which automatic PromQL routing does not enable.
- Confirm automatic routing details on #11315 before merge: empty bare
  discovery short-circuit and HTTP per-metric expansion versus whole-statement
  Native, `TableNotFound` exemption from route lookup, the `Unsupported`
  message, and aggregate-parameter/`info` permission interaction. These are
  unmerged branch details, not planner guarantees.
- Confirm symmetric post-create rejection for a legacy Flat auto-create losing
  a race to a Narthex creator, and document no-flag writes to an already
  existing Narthex logical table. Baseline writes to a bound table use its
  catalog format.
- Existing legacy Narthex tables with explicit partition rules (including
  ordinary-label tag-only or mixed tag/time rules) are not converted by merged
  #11466, which makes SQL `CREATE TABLE` reject explicit partition columns on
  new Narthex physical tables and restricts repartition targets to
  `(__table_id)` or `(__table_id, __tsid)`. Decide what preflight or
  remediation is required for those existing layouts; define and validate
  backup/restore and downgrade runbooks preserving post-cutover writes. No
  downgrade path is validated today, and existing experimental Narthex
  artifacts are not promised compatibility.

# Non-goals

- In-place conversion or rewriting of existing Flat regions/SSTs to Narthex.
- Automatic dual-write, automatic historical backfill, or background migration.
- Transparently merging one metric's history across two physical tables or two
  formats.
- Making Flat and Narthex TSIDs equal, or using TSID as a cross-format key.
- Changing the default new-table format from Flat to Narthex, deprecating
  Flat, or promising indefinite support in this RFC.
- Promising cross-version compatibility, downgrade support, or rollback of
  existing experimental Narthex artifacts.
- A global tri-state configuration option.
- Same-name migration procedures, or releasing the old name and deleting the
  source first.
- Two-API metadata stitching, presenting Narthex-only metadata as a complete
  mixed-format answer, or treating post-baseline #11276
  or unmerged #11315 as baseline capabilities.
- Implementing the unified metadata index work or #11315's automatic routing
  and legacy-query rejection in this proposal.
