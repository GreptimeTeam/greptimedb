# GreptimeDB Compatibility Test Framework

Compatibility tests verify that one GreptimeDB version can restart on state written by another version.

SQL restart tests are run via `cargo sqlness compat` and reuse the sqlness-runner infrastructure.

## Wire fixtures

Frozen protobuf fixtures are exercised by the Rust tests that own their context
conversion, not by SQLness case discovery. The
[legacy query-context fixture](wire/read_preference/README.md) checks omitted
read-preference defaulting and unrelated metadata preservation:

```shell
cargo nextest run -p session -E 'test(test_legacy_query_context_wire_defaults_to_leader)'
```

The same legacy fixture also checks that logical ALTER requests without pinned
table IDs retain their original behavior, and that new pinned IDs survive the
query-context protobuf conversion:

```shell
cargo nextest run -p common-meta -E 'test(test_pinned_logical_table_ids_wire_compatibility)'
```

The ID guard requires an updated metasrv; older metasrvs ignore the new internal
extension. Update metasrv before enabling exemplar source-schema reconciliation
on frontends. No procedure-state or protobuf fields are added.

The [native histogram Remote Read fixture](wire/native_histogram_remote_read/README.md)
checks the sampled encoder against independent Prometheus protobuf values,
including exact integer counts, custom bounds, and NaN payloads:

```shell
cargo nextest run -p servers-api -E 'test(native_histogram_remote_read_wire_fixture)'
```

The [legacy region lease fixture](wire/candidate_lease_id/README.md) checks that a
lease without a candidate lease id decodes as such and encodes to the same bytes
as before the field existed:

```shell
cargo nextest run -p store-api -E 'test(test_legacy_granted_region_wire)'
```

The [legacy sketch rank fixture](wire/sketch_rank/README.md) checks that a query
without a transform decodes as the identity transform and re-encodes to the same bytes.

```shell
cargo nextest run -p store-api -E 'test(test_rank_transform_wire)'
```

The [pending tails discard fixture](wire/discard_pending_tails/README.md) checks that
a region request discarding pending WAL tails stays at body field 24:

```shell
cargo nextest run -p store-api -E 'test(test_discard_pending_tails_request_wire)'
```

The [region statistic fixtures](wire/region_statistic_pending_tails/README.md) check that a
region statistic without pending tails decodes and encodes as before the flag existed:

```shell
cargo nextest run -p common-meta -E 'test(test_has_pending_tails_wire)'
```

The [downgrade region reply fixture](wire/downgrade_region_skip_wal_writes/README.md) checks
that a downgrade reply that reports `has_skip_wal_writes` and `write_fence_unconfirmed` as false
decodes and encodes as before the flags existed, and that a reply with the flags decodes in the
layout before them:

```shell
cargo nextest run -p common-meta -E 'test(test_downgrade_region_reply_flags_wire)'
```

The [remap manifest fixture](wire/remap_manifest_split_phase/README.md) checks that a request
without a split phase keeps its encoding, and that an older datanode decodes one with a phase:

```shell
cargo nextest run -p common-meta -E 'test(test_remap_manifest_split_phase_wire)'
```

The [table watermark fixture](wire/table_watermark/README.md) checks that the metrics of a
record batch stream without a table watermark decode and encode as before the field existed,
and that a watermark only adds its own key:

```shell
cargo nextest run -p common-recordbatch -E 'test(test_table_watermark_wire)'
```

The [Flight `GetFlightInfo` batch scan-bounds fixtures](wire/flight_scan_bounds/README.md) check
the versioned Protobuf envelope, the Arrow IPC schema and DataFusion predicates in
`FlightDescriptor::cmd`, and required work accounting in `FlightInfo::app_metadata`.

```shell
cargo nextest run -p common-query -E 'test(scan_bounds)'
```

The [`RecordBatchMetrics` estimated-rows fixtures](wire/record_batch_metrics_estimated_rows/README.md)
check that Flight Stage 1 metrics payloads without `PlanMetrics::estimated_rows` decode and
re-encode byte-for-byte unchanged, and that payloads carrying `Exact`/`Inexact` row estimates
remain readable by older Frontends:

```shell
cargo nextest run -p common-recordbatch -E 'test(test_record_batch_metrics_estimated_rows_wire)'
```

### Schema mismatch status metadata

The status encoder test checks that a schema mismatch sends code 1011 in
`x-greptime-err-code`. The Flight test checks that the client receives code
1011 and the column diagnostic after reading the first result batch.

```shell
cargo nextest run -p servers-api -p servers -E 'test(collect_recordbatch_preserves_poll_stream_status_in_tonic_status) | test(test_flight_schema_type_mismatch_after_batch)'
```

During a rolling upgrade, an older metasrv that does not recognize code 1011
can forward the error as Internal (1003) and mask the column diagnostic.

### Procedure lookup status metadata

During a rolling upgrade, a new metasrv returns gRPC `NotFound` with Greptime
code `1013` when it has no state for a valid procedure ID. An older frontend
running `procedure_state` does not recognize `1013` and reports
`Internal error: 1003` instead of the procedure-not-found message. This does
not affect HTTP clients querying the upgraded metasrv directly.

## Region option fixtures

The [legacy TWCS options](meta/twcs_options/compaction.json) are checked by mito2's
`test_legacy_twcs_options_default_to_one_group`: an absent per-window group limit
keeps the previous one-group behavior and encoding.

## Region route fixtures

The [region route with an ownership](meta/region_route/ownership.json) checks that the shape
before the field existed ignores it, and that a route without it encodes as before:

```shell
cargo nextest run -p common-meta -E 'test(test_region_route_ownership_compatibility)'
```

## Dropped table fixtures

The [record of a dropped table](meta/dropped_table/value.json) checks that the metasrv can still
read the records that were written before an upgrade:

```shell
cargo nextest run -p common-meta -E 'test(test_frozen_dropped_table_record)'
```

## Object store WAL fixtures

Frozen objects of the object store WAL are checked byte for byte by the format tests of
`log-store`. The SQL runner cannot cover the object store WAL: it owns `wal.provider`. See the
[fixture notes](wal/object_store/README.md).

## Manifest fixtures

[Region-edit fixtures](manifest/region_edit/) are exercised by mito2's Rust tests.
They cover ordinary file-edit compatibility and the supported L0/L1 SST levels.

`test_private_split_sequence_domain_compatibility` reads the hand-written
[private split edit](manifest/region_edit/private-split.json). Region 2 inherits
region 1's row sequences, but must keep the file from region 0 at its original
import barrier. The legacy edit has no `inherits_source_sequence` field.
Upgrade all readers before enabling private splits. Disabling the option does
not make inherited SSTs readable in the correct order by older binaries.
The [mailbox fixture](wire/private_split/README.md) covers legacy acknowledgements.

`test_json_path_index_manifest_compatibility` checks legacy whole-column descriptors
and round-trips the [JSON path index fixture](manifest/json_path_indexes/file-meta.json),
including built and skipped index kinds on the same path.

The inline sketch-index fixtures in `src/mito2/src/manifest/action.rs` cover both
file-level and column-level descriptors and mixed builtin/sketch indexes. They run without the enterprise feature:

```shell
cargo nextest run -p mito2 -E 'test(test_sketch_index_manifest_fixture)'
```

These fixtures verify supported-reader decoding, not downgrade support for binaries
that predate the new index types. Upgrade all manifest readers before enabling a
writer that emits these descriptors; downgrade only to readers that recognize them.
The OSS build does not generate sketch payloads, so SQL restart cases cannot create
these descriptors through an OSS writer.

The [Narthex descriptor fixtures](manifest/narthex/) pin the inline samples and
series JSON written by mito2. The samples tests also verify descriptor ownership.
`frozen_shuffled_float_byte_planes`, `frozen_decimal_float_bytes` and
`frozen_decimal_planes_bytes` pin the bytes of Float64 encodings 9, 10 and 12, and
`frozen_grid_time_bytes` those of timestamp encoding 11. Binaries that predate
encodings 10 to 12 cannot read blocks that use them or shared timestamp chunks, so
downgrading below them is not supported.
`frozen_timestamps_first_part_is_readable` opens a complete samples part written by
`0a2b405d2a`, before these encodings, with the timestamps in front of each block. It
reads all rows and a time range, with and without cached metadata pages.
`narthex_id_layout_and_legacy_selection` checks the dense and IPC ID-only descriptors,
verifies that neither layout writes key frames, and reads legacy samples after
corrupting only their key frames.
`legacy_narthex_sample_tail_keeps_physical_sequences` opens a sample SST with the
frozen legacy descriptor. Without an explicit `use_file_sequence` opt-in, local
reads retain the physical sequences even when they are all zero.
`version_1_index_reads_unpruned_and_merges_into_version_2` opens a frozen series
index of file version 1, which has no per-series time bounds, and merges it into
the current version.

Frozen region manifests that carry pending WAL tails are checked by the manifest tests of `mito2`.
No SQL statement records a pending tail. See the [fixture notes](manifest/pending_tails/README.md).

Frozen region manifests that carry the owner of the region are checked by the manifest tests of
`mito2`. No SQL statement records an owner. See the [fixture notes](manifest/region_owner/README.md).

The [Export V2 snapshot manifests](manifest/export_v2/) are checked by the unit tests of `cli`,
because no SQL statement reads or writes them:

```shell
cargo nextest run -p cli -E 'test(manifest_fixtures_round_trip)'
```

- `v2-packed.json` is the manifest of a packed Metric export written by v1.4.0-beta.2.
- `v3-first-run.json`, `v3-published.json` and `v3-pending.json` are incremental snapshots whose
  first run is not published, that have no run in progress, and whose second run is in progress.

Each file has to decode, pass `Manifest::validate_layout`, and encode to the same JSON.

## Quick Start

```shell
# Self-compat smoke test (current binary only):
cargo run -p sqlness-runner -- compat

# Test from a specific released version to current:
cargo run -p sqlness-runner -- compat --from-version v0.9.5

# Test between two local binary directories:
cargo run -p sqlness-runner -- compat --from-bins-dir ./bins/old --to-bins-dir ./bins/new

# Test a downgrade from the current build to a released binary:
cargo run -p sqlness-runner -- compat --from-bins-dir ./bins/current --to-version v1.2.1

# Run a compatibility case in standalone mode:
cargo run -p sqlness-runner -- compat --topology standalone --test-filter "downgrade_compatibility"

# Run a specific case:
cargo run -p sqlness-runner -- compat --test-filter "basic_table"

# Preview which cases would run (no services started):
cargo run -p sqlness-runner -- compat --dry-run --from-version v0.9.5

# See all options:
cargo run -p sqlness-runner -- compat --help
```

## Prerequisites

- **Docker** (for etcd): PR1 always uses Docker etcd for distributed metadata. External metadata stores are future work.
- **From binary**: Either `--from-version <version>` to auto-pull a release, or `--from-bins-dir <path>` to use a local build. The binary `greptime` must exist directly inside the given directory.
- **To binary**: Defaults to the current debug build (`target/debug/greptime`). Override with `--to-bins-dir <path>` or fetch a release with `--to-version <version>`.
- **Custom target-dir**: If you use a non-default `CARGO_TARGET_DIR`, the debug binary won't be at `target/debug/greptime`. Pass `--from-bins-dir` / `--to-bins-dir` explicitly pointing to your custom target directory. Alternatively, run `cargo build -p greptime` without a custom target-dir.

## Case Format

Each compat case is a directory under `tests/compatibility/cases/` containing three required files plus an expected output file:

```
my_case/
  case.toml       # Metadata (required)
  setup.sql       # SQL to run on the from version (required)
  verify.sql      # SQL to run on the to version (required)
  verify.result   # Expected output from verify.sql
  return.sql      # SQL to run on the from version again (optional)
  return.result   # Expected output from return.sql
```

### `case.toml` — Required Metadata

```toml
name = "my_case"
reason = "Why this compatibility case exists"
introduced_by = "PR #1234 or feature name"
topologies = ["distributed", "standalone"]
from_range = ["*"]
to_range = ["*"]
features = ["table"]
owner = "team-name"
# optional:
namespace = "my_explicit_namespace"   # defaults to sanitized directory name
```

**Required fields**: `name`, `reason`, `introduced_by`, `topologies`, `from_range`, `to_range`, `features`, `owner`.

### Old-Stage Datanode Configuration Overlay

To apply a datanode configuration overlay while running the old stage, add this
strict optional table to `case.toml`:

```toml
[old_config]
datanode = "old-datanode.overlay.toml"
```

`datanode` is required whenever `[old_config]` is present; empty tables and
unknown keys are rejected. The reference is relative to the case directory and
must remain confined to that directory. The sidecar is native datanode TOML,
which the runner loads and preflights before starting services or creating
state.

The runner first applies the datanode baseline, then merges the sidecar. Tables
merge recursively only when both values are tables. Scalars, type mismatches,
arrays, and arrays of tables replace the baseline value atomically. In
particular, `region_engine` has no special merge behavior.

Runner-owned fields cannot be changed by an overlay: `mode`, `node_id`,
`storage.data_home`, `meta_client_options.metasrv_addrs`, and `wal.provider`,
plus `wal.dir` for Raft WAL or `wal.broker_endpoints` for Kafka WAL. The runner
restores these fields to its baseline values, or deletes them when the baseline
has no value. It warns about protected-field overrides without printing their
values.

### Version-Range Filtering

`from_range` and `to_range` control which binary versions a case applies to:

| Entry | Meaning |
|-------|---------|
| `"*"` | Matches any version (including unknown). |
| `"vX.Y.Z"` or `"=vX.Y.Z"` | Matches exactly version X.Y.Z. |
| `">=vX.Y.Z"` | Matches X.Y.Z or later. |
| `">vX.Y.Z"` | Matches versions strictly later than X.Y.Z. |
| `"<=vX.Y.Z"` | Matches X.Y.Z or earlier. |
| `"<vX.Y.Z"` | Matches versions strictly earlier than X.Y.Z. |

The range list is **OR**: a case matches if **any** entry matches.

**Best-effort enforcement**: The runner tries to determine the effective version:
- `--from-version` is used directly.
- `--from-bins-dir` / `--to-bins-dir` (or the default debug build) runs `<binary> --version` to infer the version.
- When the version **cannot** be determined (e.g. binary missing or `--version` fails), non-wildcard ranges are **skipped** with a message; wildcard (`*`) ranges still match.

**Example** (`legacy_jsonb`):
```toml
from_range = ["<=v1.1.0"]
to_range = [">=v1.1.1"]
```
This case only runs when the old binary is <= v1.1.0 and the new binary is >= v1.1.1.

### CI Version Window

The CI job uses `tests/compatibility/ci.toml` to choose the small sliding
window of recent released `from` versions to test against the PR-built `to`
binary:

```toml
from_versions = ["v1.0.0", "v1.1.0"]
```

Keep this window small for PR and merge-queue latency: the goal is to catch
upgrade compatibility issues from recent releases to the latest build, not to
retest every historical version on every PR. Case-level `from_range`/`to_range`
still decides which cases run for each version pair; the CI window only decides
which old binaries are sampled. Broader historical windows belong in nightly or
release-validation workflows.

The GitHub Actions workflow delegates the window loading and compat invocation
to `.github/scripts/run-compat.py`; the workflow YAML should stay as a thin
wrapper around artifact download/extraction and this script.

`downgrade_to_versions` optionally lists releases that CI restarts after the
PR-built cluster. Those runs select the cases named `downgrade_*`, exactly one
per target version through their `to_range`, in both distributed and standalone
topologies. The oldest supported target is
v1.2.0: SSTs written since #10528 can have inverted index segments that cross
row group boundaries, and older readers return fewer rows for indexed queries
on them without an error.

### `setup.sql` — Setup Phase (From Version)

SQL statements executed on the **from** version cluster. These must succeed (any error fails the case). Setup output is NOT compared against any result file.

Rules:
- Statements are semicolon-terminated
- `--` prefix for ordinary comments
- `-- SQLNESS ...` interceptor comments follow ordinary sqlness semantics
### `verify.sql` — Verify Phase (To Version)

SQL statements executed on the **to** version cluster. Output is compared against `verify.result` in sqlness snapshot style.

### `verify.result` — Expected Output

Expected output in sqlness format. If this file is missing, the runner generates it from actual output and **fails** — the author must review, commit the generated file, and rerun.

```
<statement>;

<output>

<next statement>;

<output>

```

If output differs from expected, the run fails and `verify.result` is updated with actual output.

### `return.sql` — Return Phase (From Version)

When a case has `return.sql` and its verify phase passes, the runner restarts the cluster
with the from binary and its old-stage overlay on the same state and runs `return.sql`. Output is compared against
`return.result` the same way as `verify.result`. A downgrade case uses it to upgrade again.

## PR1 Limitations

- **Sqlness interceptors**: `-- SQLNESS ...` comments are applied per statement using the same interceptor registry as the ordinary sqlness runner, including the GreptimeDB `PROTOCOL` interceptor. For `PROTOCOL POSTGRES`, the namespace prelude uses `SET search_path` instead of `USE`. Avoid unqualified PostgreSQL-protocol table names starting with `pg_`: GreptimeDB's current PostgreSQL compatibility parser rewrites them to `pg_catalog.<table>`.
- **Distributed topology**: The compat runner starts 1 metasrv + 3 datanodes + 1 frontend + 1 flownode. Standalone compatibility runs need no external metadata store.
- **No comment-based compat config**: The compat runner does not define extra compatibility configuration in SQL comments; sqlness comments keep their normal sqlness meaning.

## Namespace Isolation

Each case runs in its own database namespace to prevent cross-case interference:

- Default namespace is derived from the case directory name (sanitized to `[a-z][a-z0-9_]*`)
- Override with `namespace` in `case.toml`
- Duplicate namespaces are **rejected** at discovery time (before version filtering)
- Before each statement, the runner executes a namespace prelude (not written to verify.result): `CREATE DATABASE IF NOT EXISTS <ns>` via gRPC; then `USE <ns>` for gRPC/MySQL statements or `SET search_path TO '<ns>'` for PostgreSQL statements.

## Batch Behavior

- The baseline (no-overlay) profile runs first. Cases whose old datanode TOML
  is semantically equivalent share one profile; profiles run serially and in
  isolation.
- Each profile has its own state and etcd lifecycle. Its overlay is applied
  only to old-stage datanodes and remains in effect through old-stage setup
  restarts. The current stage always uses a clean configuration.
- Cases run **serially** (no parallelism in PR1). Namespace state is
  session/protocol state and cannot be shared concurrently.
- Same namespace across cases is rejected.
- Without fail-fast, the runner verifies only cases whose setup succeeded.
  With fail-fast, it cleans up the active profile before stopping.
- `--dry-run` displays the selected profiles, cases, and sidecar paths without
  printing configuration values; it starts no services.

## xfail Policy (Future)

For PR1, all cases are expected to pass. Future PRs will add `xfail` support with required `issue` and `expiry` fields.

## Cross-Job Distributed State

PR1 runs setup and verify in the **same job** (same process). Cross-job artifact restore for distributed state is not supported in PR1 due to port randomization and etcd lease expiration.
