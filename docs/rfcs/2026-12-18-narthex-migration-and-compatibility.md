---
Feature Name: Narthex Migration and Compatibility
Date: 2026-12-18
Status: Draft for discussion
---

# Summary

Narthex is an experimental second SST format for metric data. Flat remains the
default for new metric physical tables and the two formats coexist. They are
not interchangeable inside one region: format is fixed at region creation, and
Flat and Narthex use different `__tsid` hashes.

This RFC does not promise cross-version compatibility, downgrade support, or
transparent migration. Existing experimental Narthex users and Flat operators
opting new tables into Narthex need an actionable path: identify the release
and artifact cohort, keep a restorable backup, rehearse in isolation, validate
representative queries and metadata, protect new writes, and stop traffic
without assuming a downgrade path.

This RFC proposes three things:

1. Route PromQL by whole statement. The engine-wide
   `query.experimental_native_promql` option stays a boolean with default
   `false`; request overrides session, which overrides the engine default. An
   explicit `true` (or global `true` with no override) requests Native and does
   not fall back. An explicit `false` rejects Narthex targets and preserves the
   existing legacy limitations for Flat. With no request/session override and
   global `false`, a non-bare discovery statement goes directly to Native with
   no format pre-check; an HTTP bare discovery selector expands per discovered
   metric and returns an empty result early when no metric matches. A named
   statement selects Native only when a resolved backing table is Narthex. The
   second argument of `info(...)` is not a discovery selector.
2. Treat migration as an explicit per-table boundary, not a conversion.
   Existing Flat history stays in its physical table. Same-name migration is a
   future option, not a procedure in this RFC: it requires an isolated
   rehearsal and a reversible switch, and does not direct operators to release
   the old name or delete the source first.
3. Do not assume the metadata endpoints form a unified mixed-format contract.
   `v1.4.0-beta.2` includes #11275's Narthex-only metadata path, which excludes
   Flat. Pinned main adds #11276's index-backed Narthex metadata path, still
   excluding Flat; #11504 separately changes Narthex extension-index ownership.
   #11315 automatic routing and unified mixed discovery remain proposals. No
   mixed response may be stitched from two APIs. Future work uses one discovery
   logic and result set with each storage owner choosing its reader.

# Operator scope and concrete cases

- **Existing experimental Narthex users** already have physical tables using
  `sst_format = 'narthex'` (or data written with `experimental_narthex=true`).
  Identify the release and artifact cohort: pre-XXH3 TSID artifacts, legacy
  sparse-key layouts, beta.2 series-file sketches, and pinned-main
  samples-owned sketches are not one compatible class. Do not assume an upgrade
  or binary rollback is compatible. Record formats and versions, keep samples
  and `.series` label indexes together, prove a restore, pause or buffer new
  writes, keep the last known-good deployment and source, account for queued
  retries and deltas before resume, and never send existing Narthex data to an
  older incompatible reader.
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
  metadata and omits Flat; in `v1.4.0-beta.2` ordinary metadata scans are
  sample-backed with exact time bounds, while pinned main uses #11276's marked
  index-backed reads with approximate window bounds. With it OFF, legacy
  endpoints keep their PromQL grid and selector limits. Validate autocomplete
  separately from queries: missing Flat autocomplete entries are expected on
  the Narthex path and are not proof of missing query data.
- During an incident, an operator needs to know the release and artifact
  cohort, whether a query took Native or legacy, which physical format a table
  uses, whether a restore is available, and which post-cutover writes a
  rollback would lose.

# Pinned release, main, and proposals

- **Release [`v1.4.0-beta.2`](https://github.com/GreptimeTeam/greptimedb/releases/tag/v1.4.0-beta.2)**:
  tag `34a9743d6ee1dad10280bb3342e75e99427162de`. The release sync includes
  #11275, #11441, and #11466 (plus intervening sync commits). It does **not**
  include #11276, #11451, or #11504.
- **Pinned main**: `4cfb89deac32faaca041055608002c25411c74d2`. It includes the
  release content plus #11276, #11451, and #11504.
- **Not in either pin**: #11315 automatic PromQL routing and unified mixed
  metadata discovery are proposals.

| Area | `v1.4.0-beta.2` (`34a9743d6ee`) | Pinned main (`4cfb89deac3`) |
| --- | --- | --- |
| Format and mutation | `FormatType` is `PrimaryKey`, `Flat`, or `Narthex` ([sst.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/mito2/src/sst.rs#L62-L85)). Data regions choose `flat` unless `sst_format=narthex` is requested ([options.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/metric-engine/src/engine/options.rs#L79-L86)). `ALTER` refuses changing a region to or from Narthex ([handle_alter.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/mito2/src/worker/handle_alter.rs#L314-L330)); copy and remap refuse mixed Parquet/Narthex regions ([handle_copy_region.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/mito2/src/worker/handle_copy_region.rs#L233-L242), [remap_manifest.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/mito2/src/remap_manifest.rs#L284-L291)). Imported files must match the region format; series indexes require Narthex; Narthex accepts one value field ([options.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/mito2/src/region/options.rs#L223-L270)). | Same. |
| TSID | Flat/PrimaryKey uses FxHash; Narthex uses XXH3-128. Every write path selects the hash from the region's actual SST format or catalog physical options ([tsid.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/mito-codec/src/tsid.rs#L120-L148)). | Same. |
| Writes | `experimental_narthex=true` on the Prometheus remote-write HTTP path marks the request ([hints.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/session/src/hints.rs#L33-L36), [prom_store.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/servers/src/http/prom_store.rs#L100-L102)). Auto-create uses Narthex and rejects an existing non-Narthex physical target; a post-create check covers a concurrent creator ([insert.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/operator/src/insert.rs#L1116-L1121), [insert.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/operator/src/insert.rs#L2550-L2615)). Requests without the flag retain Flat auto-create; writes to an already-bound logical table use its catalog format. Symmetric no-flag race rejection is not implemented. | Same. |
| Queries and failures | `query.experimental_native_promql` is a boolean defaulting to `false`; request overrides session `SET` over engine default ([options.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/query/src/options.rs#L170-L176), [options.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/query/src/options.rs#L215)). The legacy planner is selected when the option is unset. A Native planner decline fails with its reason and does not fall back ([native.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/query/src/promql/planner/native.rs#L640-L670)); `greptime_query_native_promql_declined_total{reason}` exists ([metrics.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/query/src/metrics.rs#L158-L167)). | Same. Automatic routing (#11315) is not included. |
| Authorization | Discovery scope is `Unrestricted` when Native is not requested, or when the checker does not use table targets. Otherwise it lists catalog metric-engine logical tables and keeps allowed metrics ([instance.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/frontend/src/instance.rs#L1884-L1968)). `do_query_parsed` prepares scope before target permission checks ([instance.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/frontend/src/instance.rs#L2027-L2063)). | Same. |
| Storage and indexes | Samples and `.series` indexes are paired. Scans discover persisted series only from indexes whose time bounds overlap assigned sample SSTs: an absent index hides persisted series, and an unreadable index fails an ordinary scan. Labels come from `.series` even for legacy sparse-key files; `series_blocks_id`/`arrow_ipc_id` omit sparse keys and older binaries reject those layout names ([mito-samples.md](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/docs/formats/mito-samples.md#L65-L91), [mito-series.md](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/docs/formats/mito-series.md#L22-L39)). Narthex extension sketches (KLL/HLL/MG, when configured) publish on series files ([registry.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/mito2/src/sst/index/registry.rs#L190-L205)). Collision and out-of-order counters exist ([promql metrics](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/promql/src/metrics.rs#L19-L23), [mito metrics](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/mito2/src/metrics.rs#L529-L533)). | #11504 moves Narthex extension sketches to a samples-owned sidecar ([narthex.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/mito2/src/sst/narthex.rs#L134-L165), [registry.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/mito2/src/sst/index/registry.rs#L190-L209)). Series-file sketch descriptors are ignored and series indexes are never sketch candidates ([index_snapshot.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/mito2/src/engine/index_snapshot.rs#L52-L55)); statistics rebuild as samples files are rewritten; compaction rebuilds from output rows; generic rebuild skips Narthex samples ([handle_rebuild_index.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/mito2/src/worker/handle_rebuild_index.rs#L297-L304)); Narthex sketches require `__table_id` or `__tsid` ([options.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/mito2/src/region/options.rs#L272-L297)). Labels remain only in `.series`; never rebuild labels from samples alone. |
| Partitions | #11466 rejects explicit partition columns on new Narthex physical tables and restricts repartition targets to `(__table_id)` or `(__table_id, __tsid)` even for `append_mode` ([ddl.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/operator/src/statement/ddl.rs#L695-L708), [ddl.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/operator/src/statement/ddl.rs#L2702-L2728)). Existing layouts are not converted. Legacy ordinary-label tag-only or mixed tag/time rules can fail sample compaction with a missing partition tag and delay index TTL. No `metric_table_partitions`. | Same #11466 behavior ([partition.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/operator/src/statement/partition.rs#L51-L63), [ddl.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/operator/src/statement/ddl.rs#L2723-L2749)). #11451 adds CREATE-only `metric_table_partitions='N'`, hashing `__table_id` into N ranges ([metric.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/operator/src/statement/partition/metric.rs#L72-L105), [requests.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/table/src/requests.rs#L315-L321)); it is not in the tag and does not relax explicit partition rules. |
| Metadata | #11275 switches `/labels`, `/label/<name>/values`, and `/series` to a Narthex-only path when the effective Native option is ON (URL/form `experimental_narthex`, session `SET`, or engine default), excluding Flat, enforcing permissions, and ignoring hints-only headers ([prometheus.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/servers/src/http/prometheus.rs#L928-L945), [prometheus.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/servers/src/http/prometheus.rs#L2004-L2022), [prometheus.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/servers/src/http/prometheus.rs#L2877-L2896)). OFF keeps legacy PromQL grid/selector behavior. Ordinary scans are sample-backed with exact time bounds; `__name__`, `__field__`, and database label-values use catalog/dedicated branches ([promql.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/frontend/src/instance/promql.rs#L160-L174), [promql.rs](https://github.com/GreptimeTeam/greptimedb/blob/34a9743d6ee1dad10280bb3342e75e99427162de/src/frontend/src/instance/promql.rs#L450-L566)). No metadata-only `.series` reader. | #11276 marks native metadata scans and reads live `.series` blocks/memtable keys without opening `.samples` ([promql.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/frontend/src/instance/promql.rs#L75-L87), [hints.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/session/src/hints.rs#L32-L35)). Time filtering returns an approximate index-window superset; tag and `__table_id` predicates are evaluated exactly. Missing/unreadable required metadata, partial assignments, and unsupported predicates or projections error without partial results or sample fallback ([prepared/narthex.rs](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/src/mito2/src/read/series_scan/prepared/narthex.rs#L91-L102)). Catalog-only special branches remain; Flat is still excluded. #11276 adds no persisted format change. |

Compatibility fixtures verify supported-reader decoding, not downgrade support
for binaries predating the new index types or layout names
([tests/compatibility/README.md](https://github.com/GreptimeTeam/greptimedb/blob/4cfb89deac32faaca041055608002c25411c74d2/tests/compatibility/README.md#L126-L140)).

## Artifact cohorts

Do not treat `sst_format = 'narthex'` as one compatible class. Record the
producing build/version per physical table and distinguish:

- Pre-#11119 experimental artifacts using FxHash TSIDs versus current XXH3-128
  Narthex TSIDs. Never compare or reuse TSIDs across formats or cohorts.
- Legacy sparse-key sample layouts (`series_blocks`, `arrow_ipc`) versus
  ID-only layouts (`series_blocks_id`, `arrow_ipc_id`). Both require `.series`
  label indexes; ID-only layouts omit sparse keys.
- `v1.4.0-beta.2` series-file extension sketches versus pinned-main
  samples-owned extension sketches (#11504). Series-file descriptors are
  ignored on pinned main and statistics rebuild as samples files are rewritten.
- Legacy explicit partition rules versus the supported
  `(__table_id)`/`(__table_id, __tsid)` targets.
- Pinned main's `metric_table_partitions` is absent from the tag; verify binary
  support before using it.

Never point an older reader at a newer cohort; no downgrade is validated.
Extension sketches are statistics, not label authority: `.series` indexes
remain indispensable for labels even in legacy sparse-key layouts.

Published action for pre-#11119 Narthex users: back up, export logical rows
with a compatible source, and re-ingest into new Narthex tables to establish
consistent identity. Do not mix writes across cohorts; existing rows are not
migrated, and exemplar identities change. By contrast, #11276 alone changes
only metadata reads on pinned main and requires no export or re-ingest
conversion beyond normal preflight and validation.

# Proposal A: whole-statement automatic Native PromQL

## Effective option and route

The global `query.experimental_native_promql` key remains a boolean defaulting
to `false`. No global third state or new configuration key is introduced.
Request and session values override it as today, request taking precedence.
The table reflects the unmerged #11315 proposal; it is not in either pin.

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
  `__tsid`. Exception: HTTP bare vector/matrix discovery selectors are expanded
  per discovered metric by the HTTP handler in both enabled Native and
  automatic modes; do not promise one whole-statement or physical plan for a
  bare selector. TQL follows the planner route and does not use the HTTP
  bare-selector split.
- Named routing includes renamed routes. A missing named table is exempt from
  route lookup (`TableNotFound` leaves the normal legacy missing-metric
  answer), and `info` counts its base and aggregate parameters while excluding
  its label selector from discovery. Do not read samples or series indexes to
  decide a route.
- Check operation permission and statically named targets before protected
  output or route errors. Discovery lists candidate logical metric tables
  first and then filters them by authorization: denied discovery candidates
  are omitted and their format or existence is never revealed; a denied named
  target fails with the permission error. Resolve current physical bindings
  through the table route or scan binding after a rename or recreation.
- For explicit `false`, legacy discovery authorizes static and discovered
  targets together and checks Narthex backing before the 1024-name expansion
  limit; return the first error without partial data. An empty discovery
  returns empty without scanning. #11315 also prepares discovery scope unless
  the option is explicitly `false`.
- Automatic PromQL routing does not enable #11275's option-controlled Narthex
  metadata.

## Failure behavior

- If Native is required and the Native compiler declines the statement, return
  a non-retryable `Unsupported` error with the decline reason and increment
  `greptime_query_native_promql_declined_total{reason}`. Do not fall back.
- If explicit `false` meets any authorized Narthex target, including a
  discovery match, return a non-retryable `Unsupported` error before scanning
  or returning a partial result. #11315 uses the existing
  `Legacy PromQL cannot query Narthex-backed table ...` message; keep the
  existing permission behavior unchanged.
- A pure Flat statement on the legacy route keeps its existing behavior,
  errors, and limitations. `EXPLAIN` follows the same resolved route and error
  rules; its plan must reflect the chosen route.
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
bytes, or series-index keys. Narthex labels come from `.series` indexes and must
be preserved with samples; new ID-only sample layouts omit sparse keys and
pinned-main samples store no labels, so never rebuild labels from samples
alone. Extension sketches are statistics: pinned main ignores series-file
sketch descriptors and rebuilds statistics as samples files are rewritten.
Flat artifacts are never reused.

## Write binding, protected new writes, and same-name retries

- A Narthex-intent write resolving to an existing Flat physical target is
  rejected, including a concurrent creator losing the race after preflight.
- A request without the Narthex intent retains the Flat auto-create path; a
  write to an already-existing logical table resolves that table's immutable
  format. Symmetric no-flag rejection when a Flat auto-create loses a race to
  a Narthex creator is not implemented in either pin: pause or drain old
  remote-write clients and retry windows, or use a new name.
- Once a target is resolved, all rows of that request use the region's format
  for TSID and encoding; there is no per-row format switch.
- Retrying an ambiguous write is a new resolution. If the name was rebound,
  the retry is rejected by its creation intent or can land in the new table
  for an existing target. The server cannot distinguish an old-client retry
  from new traffic. A same-name cutover must drain old writers and retry
  windows, or use a new name; no cross-format replay is provided.
- Protect new writes during cutover: stop or buffer old writers, keep Narthex
  intent on new writes, and never let a legacy no-flag auto-create race a
  Narthex creator. After cutover, preserve new samples, `.series` indexes, and
  any samples-owned sketch sidecars before any rollback or restore.

# Metadata endpoints and index work

The relevant endpoints are `/labels`, `/label/<name>/values`, and `/series`;
`/api/v1/metadata` is catalog-backed and excluded.

- **`v1.4.0-beta.2` (#11275, not #11276):** When the effective Native option
  is ON, these endpoints use Narthex-only metadata scans: Flat is excluded,
  permissions are enforced, and hints-only headers do not enable the path.
  Ordinary label/series/label-value scans are sample-backed and apply exact
  time bounds. `__name__`, `__field__`, and database label values use
  catalog/dedicated branches (some still scan when ordinary matchers are
  present). There is no #11276 index-backed metadata reader at this pin. With
  the option OFF, legacy `/labels` and `/series` evaluate PromQL over a grid
  with selector restrictions, and `/label/<name>/values` keeps its dedicated
  branches and scan rules.
- **Pinned main (#11276):** Marked native metadata scans read live `.series`
  index blocks and live memtable keys without opening `.samples`. Time
  filtering returns an approximate index-window superset; tag and
  `__table_id` predicates are evaluated exactly. Missing or unreadable required
  metadata, partial file assignments, unsupported memtable key metadata,
  unmodeled predicates, and unsupported projection columns return an error
  without a partial result and never fall back to reading samples. Catalog-only
  special branches remain; Flat is still excluded. #11276 changes only this
  read path and adds no persisted format change.
- **Separate pinned-main change (#11504):** Narthex extension sketches move
  from series-index files to samples-owned sidecars. Series-file sketch
  descriptors are ignored; existing statistics rebuild as samples files are
  rewritten; compaction rebuilds from output rows; generic index rebuild skips
  Narthex samples; sketches are accepted only on `__table_id` or `__tsid`.
  This does not replace `.series` label indexes: labels still live only in
  `.series`, and ID-only samples omit sparse keys.

Operator consequence: on a mixed schema with the Native option ON, `/labels`,
`/label/<name>/values`, and `/series` omit Flat metrics by design. That is a
Narthex-only metadata answer, not a unified mixed answer and not evidence that
Flat data or queries are missing. On pinned main, approximate index-window
results are not exact-time guarantees; missing/unreadable metadata is an error,
not a reason to retry samples. Do not stitch the legacy and Narthex APIs to
manufacture one response.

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

- **Identify release, cohort, and deployment versions:**
  - Record deployed metasrv, datanode, and frontend versions. Verify on the
    actual binaries whether they include #11275, #11441, #11466, #11276,
    #11451, and #11504; do not assume pinned-main features exist in
    `v1.4.0-beta.2` or that older binaries read newer Narthex layouts or
    samples-owned sketch sidecars.
  - Per physical metric table, inspect persisted `sst_format` through table
    options (for example `SHOW CREATE TABLE <physical_table>`) and region
    metadata; verify logical-to-physical bindings in catalog metadata,
    including renamed or recreated physical tables. Record table IDs, schema,
    retention/TTL, partition rules, and artifact cohort (pre-XXH3 TSID,
    sparse-key vs ID-only layout, beta.2 vs pinned-main sketch ownership,
    legacy partition rule). `sst_format = 'narthex'` alone does not identify
    a compatible cohort.
  - Confirm every datanode and frontend understands the target cohort before
    any Narthex create or write. No compatibility guarantee applies; older
    binaries reject newer Narthex layout names, and compatibility fixtures are
    forward-reader evidence, not downgrade proof.
- **Release-specific metadata check:**
  - On `v1.4.0-beta.2`, expect #11275 Narthex-only ordinary metadata scans that
    are sample-backed with exact time bounds and special catalog/dedicated
    label branches; there is no #11276 index-only metadata reader.
  - On pinned main, expect #11276 marked metadata scans to read `.series`
    indexes and memtable keys without `.samples`, return approximate
    index-window supersets, and error on missing/unreadable required metadata
    without partial results or sample fallback. Record configured Narthex
    sketches; #11504 accepts them only on `__table_id`/`__tsid` and rebuilds
    statistics as samples files are rewritten.
- **Legacy partition remediation:**
  - Do not create new Narthex physical tables with explicit partition columns.
    For an existing Narthex physical table with an explicit rule (ordinary
    label tag-only or mixed tag/time, time-only, value, etc.), record the rule
    and back up before compaction or upgrade. Narthex sample compaction cannot
    reapply rules requiring ordinary labels and can fail with a missing
    partition tag and delay index TTL.
  - Isolate, back up, and rehearse one of: (a) repartition the existing table
    only to an accepted target `(__table_id)` or `(__table_id, __tsid)` with a
    valid rule for those columns, when the target validates and post-change
    compaction/queries/index TTL pass; or (b) keep the old table and create a
    new Narthex physical table with no explicit partition columns under a new
    logical name, backfill/validate, and keep the source until acceptance.
    Upgrades do not convert legacy partition layouts, and there is no in-place
    format conversion. If neither option is validated, stop writes and
    compaction and keep the last known-good deployment.
  - On pinned main only, a Narthex physical table without explicit partition
    columns may still use CREATE-only `metric_table_partitions='N'`, hashing
    `__table_id` into N ranges; it is absent from `v1.4.0-beta.2` and does not
    relax the explicit partition restrictions. `PARTITION ON COLUMNS` and
    `metric_table_partitions` cannot be combined.
- **Storage preflight:**
  - For existing Narthex tables, verify samples and `.series` indexes are
    paired and readable: an absent overlapping index hides persisted series,
    and an unreadable index fails ordinary scans; pinned-main marked metadata
    reads error instead of partially answering or falling back. Labels cannot
    be reconstructed from samples alone, especially in ID-only layouts. Plan
    the consistent recoverable snapshot required below.

## Backup and isolated rehearsal

- Take a consistent recoverable snapshot, not merely a copy of object files:
  include catalog metadata (logical/physical bindings, schema, retention/TTL,
  table options), region manifests, object files (samples, `.series` indexes,
  and pinned-main samples-owned sketch sidecars), and acknowledged writes not
  yet flushed. Quiesce writes or include the unflushed acknowledged state so
  the snapshot is recoverable as a point in time. Verify it restores to an
  isolated target and check canonical output. Keep the old Flat table and
  backup until acceptance passes. A pre-cutover snapshot does not contain
  later writes.
- Rehearse the intended migration path (new name, schema, database, or new
  Narthex table) on a restored isolated deployment with the same versions and
  artifact cohorts. Rehearse any supported legacy partition repartition there
  first. Same-name migration remains a future option: rehearse only an
  isolated switch with a reversible step; do not turn it into an in-place
  recipe or delete/rename-away the source or release its name.

## Validation

- Compare per-table row counts, min/max timestamps, and sorted canonical rows
  including all label names/values and value fields. Exclude `__tsid` from
  comparison because the hash changes with format/cohort. Validate labels from
  restored `.series` indexes, not from samples; verify sample/index pairing and
  report any expected sketch rebuild separately from label/data loss.
- Run representative PromQL queries (aggregations, label matching, native
  histograms where applicable, `info`, and single-format and mixed statements
  after cutover) against expected results. Check for missing series at the
  cutover boundary and duplicate timestamps from overlapping backfill.
- Validate autocomplete separately from queries: exercise `/labels`,
  `/label/<name>/values`, and `/series` alongside PromQL queries. When the
  Native metadata option is ON, confirm missing Flat autocomplete entries are
  expected and Flat queries still return expected data through the appropriate
  route. On `v1.4.0-beta.2`, ordinary metadata scans use exact time bounds; on
  pinned main, confirm marked metadata returns an approximate index-window
  superset and errors on missing/unreadable required metadata without partial
  results or sample fallback. Do not treat autocomplete omission or index-window
  superset differences as data loss.
- Verify readable series indexes and sample pairing, retention/TTL behavior,
  the intended partition rule, and post-upgrade sketch behavior (#11504).
  Watch `greptime_promql_narthex_tsid_collision_samples_dropped_total` and
  `greptime_mito_narthex_out_of_order_samples_skipped_total` if the workload can
  trigger them. Confirm old clients and queued retries cannot write after the
  cutover or race a same-name creator.

## Stop, rollback, and post-cutover writes

- **Stop before cutover or rollback:** if validation, rehearsal, partition
  remediation, or upgrade checks fail, stop before moving traffic. A Flat
  opt-in keeps traffic and writes on the old Flat table. An existing
  experimental Narthex source pauses or buffers new writes and keeps the last
  known-good deployment and source. Preserve source, samples/indexes/sketch
  sidecars, and backup. Account for queued retries, buffered writes, and deltas
  before resuming; never send existing or newer-cohort Narthex data to an
  older incompatible reader. Nothing requires converting or deleting the
  source.
- **Protect post-cutover writes:** before any restore, rollback, or cleanup,
  preserve new samples, `.series` indexes, sketch sidecars, and catalog
  metadata, account for queued retries and deltas, and reconcile new writes
  separately. Never restore a pre-cutover backup over new writes.
- **No validated downgrade:** this RFC provides no downgrade path. Do not
  downgrade metasrv, datanode, or frontend after a Narthex region exists unless
  the rollback path is validated for the same artifact cohort; a partial
  downgrade can strand manifests and object files, and #11504 samples-owned
  sketches, ID-only layouts, and pre-XXH3 TSID cohorts are not downgrade
  targets. Never roll back one layer mid-backfill or mid-cutover; restore
  catalog and object store consistently.
- **Rolling upgrade:** use **metasrv -> datanode -> frontend** in that order.
  Do not create or write Narthex tables, or rely on automatic routing, until
  every datanode and frontend is ready. If #11315 automatic routing is adopted,
  it adds no separate enable switch: a mixed frontend window affects unstated
  traffic immediately, so do not route to an old frontend relying on a request
  option. Send reads of existing Narthex data only to upgraded frontends, and
  never send existing Narthex data to an older incompatible reader.

## Observability

- Inspect physical table `sst_format`, artifact cohort, and catalog
  logical-to-physical binding as above. Use the resolved plan or `EXPLAIN` to
  see whether a statement took Native or legacy,
  `greptime_query_native_promql_declined_total{reason}` for refused Native
  statements, and the Narthex collision and out-of-order counters named above
  for ingestion checks. No new route flags or telemetry names are specified
  here; future route telemetry, if added, must stay low-cardinality and avoid
  table names and user labels.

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
| Write race | Narthex and legacy auto-create same name concurrently | Narthex-intent loser rejected if target is Flat; symmetric no-flag rejection is not implemented in either pin; drain writers or use a new name |
| Format mutation | `ALTER` or copy/remap existing Flat region to Narthex | Rejected; no in-place conversion |
| Same-name retry | Old retry arrives after a same-name cutover | No automatic cross-format replay; drain retries or use new name; preserve post-cutover writes |
| History and labels | Flat history backfilled into same-name Narthex table; ID-only layout without sparse keys | Canonical rows/ranges match; `__tsid` differs and is not compared; labels come from `.series` indexes, never rebuilt from samples alone |
| Metadata release ON | `v1.4.0-beta.2`, `/labels`, `/label/<name>/values`, `/series` over mixed schema, effective Native option ON | Narthex-only; Flat omitted; permissions honored; ordinary scans sample-backed exact time; special catalog branches; no two-API stitching |
| Metadata pinned-main ON | Pinned main, same endpoints over mixed schema, effective Native option ON | Narthex-only; Flat omitted; marked index-backed reads return approximate index-window superset; required metadata failure errors without partial result or sample fallback; no persisted format change from #11276 alone |
| Metadata autocomplete vs queries | Native ON mixed schema; compare `/labels`, `/series`, values with Flat queries | Flat autocomplete absent as expected; Flat queries still return expected data; not data loss |
| Ordinary scan missing index | Restore Narthex samples without matching `.series` index, or unreadable index | Missing overlapping index hides persisted series; unreadable index fails ordinary scan; restore samples and indexes together |
| Marked metadata missing index | Pinned-main marked metadata read with missing/unreadable required metadata | Error without partial result and without sample fallback |
| Index/statistics restore | Restore samples, `.series` indexes, and samples-owned sketch sidecars | Labels survive in `.series`; #11504 sketch descriptors on series files are ignored and statistics rebuild as samples files rewrite; never rebuild labels from samples alone |
| Partition preflight/remediation | New Narthex table with explicit partition columns; legacy table with ordinary-label or mixed rule; supported repartition target | CREATE rejected; existing layout not converted; legacy compaction can fail/delay TTL; only `(__table_id)` or `(__table_id, __tsid)` repartition targets accepted after rehearsal, or move to a new Narthex physical table under a new name and keep the source |
| Hash partitions availability | `metric_table_partitions` on `v1.4.0-beta.2` vs pinned main | Absent on tag; available only on pinned main, hashes `__table_id`, cannot combine with `PARTITION ON COLUMNS`, does not relax explicit partition restrictions |
| Upgrade and cohorts | Mixed-version cluster or mixed artifact cohorts during rollout | Order metasrv -> datanode -> frontend; no Narthex creation/writes until all datanodes/frontends ready; mixed frontend window affects unstated traffic immediately if #11315 is adopted; existing Narthex reads only to upgraded frontends; never send newer cohort to older incompatible reader |
| Stop and rollback | Validation fails before cutover, upgrade/rollback fails, or writes occur after cutover | Before moving traffic stop, preserve source/backup; Flat opt-in keeps old Flat; existing Narthex pauses/buffers writes, keeps last known-good deployment/source, accounts for queued retries/deltas before resume, never sends Narthex to older reader; after cutover preserve new writes/indexes/sidecars before restore; no validated downgrade; pre-cutover backup lacks new writes |
| Backup | Restore a consistent recoverable snapshot of catalog, manifests, objects, and unflushed acknowledged writes; compare canonical output | Snapshot is recoverable as a point in time, not object copies alone; counts, tags, timestamps, values match; TTL/schema preserved; index/sample pairing verified; sketch rebuild reported separately |

# Open items

- Design unified metadata discovery across Flat and Narthex, including each
  storage owner's reader choice, and measure Flat projected `DISTINCT` versus
  legacy cost. #11275 and #11276 remain Narthex-only metadata paths; reconcile
  #11315's automatic query routing with #11275's option-controlled Narthex
  metadata path, which automatic PromQL routing does not enable.
- Confirm automatic routing details on #11315 before merge: empty bare
  discovery short-circuit and HTTP per-metric expansion versus whole-statement
  Native, `TableNotFound` exemption from route lookup, the `Unsupported`
  message, and aggregate-parameter/`info` permission interaction. These are
  unmerged branch details, not planner guarantees.
- Confirm symmetric post-create rejection for a legacy Flat auto-create losing
  a race to a Narthex creator, and document no-flag writes to an already
  existing Narthex logical table. Both pins write to a bound table using its
  catalog format.
- Legacy Narthex tables with explicit partition rules (including
  ordinary-label tag-only or mixed tag/time rules) are not converted by #11466.
  The preflight and remediation steps above use an accepted repartition target
  or a new Narthex table under a new name; no automated conversion or
  downgrade runbook is validated. Any future migration or rollback procedure
  must preserve post-cutover writes and cover each artifact cohort (pre-XXH3
  TSID, legacy sparse-key layouts, beta.2 series-file sketches, and pinned-main
  samples-owned sketches).

# Non-goals

- In-place conversion or rewriting of existing Flat regions/SSTs to Narthex.
- Automatic dual-write, automatic historical backfill, or background migration.
- Transparently merging one metric's history across two physical tables or two
  formats.
- Making Flat and Narthex TSIDs equal, or using TSID as a cross-format key.
- Changing the default new-table format from Flat to Narthex, deprecating
  Flat, or promising indefinite support in this RFC.
- Promising cross-version compatibility, downgrade support, or rollback of
  existing experimental Narthex artifacts, including across TSID, layout,
  sketch-ownership, or partition-rule cohorts.
- Rebuilding labels from samples alone, dropping `.series` indexes, or
  treating #11504 extension sketches as label authority.
- A global tri-state configuration option.
- Same-name migration procedures, or releasing the old name and deleting the
  source first.
- Two-API metadata stitching, presenting Narthex-only metadata as a complete
  mixed-format answer, or treating #11276's approximate superset as exact-time
  or unified metadata, or treating unmerged #11315 as available in either pin.
- Implementing the unified metadata index work or #11315's automatic routing
  and legacy-query rejection in this proposal.
