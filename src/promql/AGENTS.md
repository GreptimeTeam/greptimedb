# promql — Agent & Contributor Guide

Navigation map for `src/promql`. Repo-wide invariants:
[`.agents/architecture-invariants.md`](../../.agents/architecture-invariants.md).

`promql` owns PromQL evaluation: series/evaluated data, range and instant
functions, vector matching and extension operators. Statement planning lives in
`src/query/src/promql/`.

## Module map

| Area | Path | Entry point |
| --- | --- | --- |
| Data model | `src/promql/src/grid_series.rs`, `src/promql/src/evaluated.rs` | Grid series and evaluated chunks |
| Evaluation | `src/promql/src/range_eval.rs`, `src/promql/src/instant_eval.rs` | Range and instant evaluation |
| Kernels | `src/promql/src/functions.rs`, `src/promql/src/functions/` | PromQL functions |
| Matching | `src/promql/src/vector_match.rs` | Binary vector matching |
| Extension operators | `src/promql/src/extension_plan.rs`, `src/promql/src/extension_plan/` | Logical and physical extension nodes |
| Native model | `src/promql/src/native/` | Bound tree, execution, metrics and display |
| Native compiler | `src/query/src/promql/native_compile.rs` | PromQL AST to native tree |

## Native execution boundary

Native PromQL is an experimental evaluation route alongside the existing
DataFusion PromQL path, in standalone and distributed deployments. A region may supply multiple scan partitions.
Where a boundary must answer one logical series once, `SeriesRepartitionExec`
merges that identity's fragments and recomputes a single close for it. A table
partitioned on a non-tag column splits series across regions; the planner reads
such a selector through `RawSeriesSource` and merges the fragments above the
regions, keyed by the raw primary key, which every region must report
identically for one series. Do not describe partition-local work as a global
series merge.

Vector operations use the existing vector-matching semantics; do not describe
them as pairing only corresponding child series. A single-input operation can
independently map N series to N outputs. Aggregation placement must respect its
stage: `Complete` is valid only when the execution sees all contributions to
each group. Partitioned aggregation requires `Partial` state per input partition
followed by `Final` aggregation of that state. Do not claim that a complete
aggregate on each scan partition is globally complete.

The native `timestamp` operation evaluates on its input grid. A tree without
a source (a literal, `time()`, `vector(s)`) is materialized on its bound grid
without a scan. Native answers every numeric field as Float64, as a Prometheus
sample is a float64: integer samples are cast before any fold, and a bare
selector, `sum` or `count` publishes Float64 where the legacy path keeps the
field's integer type or builds Int64. Native SQL/TQL output is not necessarily
schema-identical to legacy output.

The native tree and its compiler describe the implemented model, not the whole
PromQL surface. Keep comments aligned with executable nodes and kernels rather
than listing an exhaustive function allowlist. In range functions,
`double_exponential_smoothing`, `mad_over_time`, and `ts_of_*_over_time` are
experimental in Prometheus; `first_over_time` is not.

## Change coupling

Distributed extension operators need matching handling in the Substrait
serializer (`src/common/substrait/src/extension_serializer.rs`), the physical
`PromExtensionPlanner`, and `check_extension_plan`
(`src/query/src/dist_plan/commutativity.rs`). Process-local native nodes must
not be treated as serializable or distributed operators. New logical extension
nodes also need a physical planner reachable from
`DfQueryPlanner::create_physical_plan`, assembled in
`src/query/src/query_engine/state.rs`.

A `FusedSeries` over more than one table runs a per-series window in the region
when each selector's route proves its series stay complete in one region: the region
evaluates the window and ships evaluated frames through its merge scan. This
placement covers Float trees only; Histogram trees keep the existing segmentation
path rather than moving to the frontend. Shapes that need a whole-vector view or
drop a metadata label used as a logical tag stay on the frontend.
A fixed-`k` `topk`/`bottomk` over a directly placeable Float per-series prefix is cut
as a candidate: each scan partition ranks the whole series it holds and ships
evaluated candidate frames, the frontend applies the same ranking once over them, and
operations above that ranking stay in the same frontend tree. The analyzer admits the
candidate only as the direct child of the fused node ranking its one frame input; a
dynamic `k`, a route split across regions, a subquery grid or more than one source
keeps the ranking on the frontend. The candidate is the one `FusedSeries` whose tree
is that isolated ranking over a raw per-series input: it keeps the scan's partition
width only while its input proves one complete per-series scan whose labels the
prefix keeps apart, so the prefix is not gathered into one partition first.
A canonical merge keeps its proven per-series prefix in the region and reads the
evaluated frames; an unproven route reads `RawSeriesSource` raw frames. The frame
schema is compared exactly at the merge scan, so its declaration and the region's
output change together.

A `RawSeriesSource` over a metric-engine physical table merges stored series
that share a label set (`SeriesRouting::RawLabelSet`). The flag is not
serialized, and standalone hands the region the logical plan unserialized, so the
dist planner clears it (`RawSeriesSource::for_regions`) in the plan it gives
`MergeScanExec` and puts the router above the merge scan. Without a dist planner
(e.g. flownode), `plan_raw_series_source` puts the router above the region scan.

## Comments and tests

Docs on public items state the contract: inputs, guarantees, errors. Private
comments record only what code cannot: Prometheus quirks (name the Prometheus
function), memory-accounting preconditions, finality and ordering invariants.
Do not restate code, narrate history ("used to", "this change"), or point at
other comments. When a comment explains why a state cannot occur, prefer a type
that rules it out.

A new test must catch a concrete failure that existing tests and golden cases
would miss: an unreached branch, or a wrong result on a reached one (e.g. the
sign of a zero). Kernel values belong in golden cases, not in executor tests.

## Gotchas

A series closes exactly once per input series, on the chunk that says so—not
once per final label set. A label-rewriting operation may cause distinct input
series to share final labels, and each still closes on its own chunk. The
closing chunk is the only way a consumer distinguishes “nothing more here”
from “no more input”; dropping it leaves a series open. Consumers must
preserve this per-series finality, including sparse trailing empty chunks. A
merge above them must not mistake a second close for a defect. A child that
merges regions must recompute finality globally rather than pass through a
region-local flag.

## Validation

```bash
cargo nextest run -p promql
cargo nextest run -p query          # planner and native-compile changes
cargo sqlness bare -t <case>        # PromQL cases under tests/cases/standalone/common/promql/
```
