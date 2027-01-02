---
Feature Name: Row-group metadata counts for Mito
Tracking Issue: https://github.com/GreptimeTeam/greptimedb/issues/8126
Date: 2026-12-21
Author: "@Aumnertic"
---

# Count independent Parquet row groups in Mito

## Summary

For a scalar `COUNT(*)`, Mito can sometimes count whole SSTs from metadata and scan the rest. This proposal keeps that count and asks which Parquet row groups in the remaining SSTs can also be counted from already-decoded footers. The optimizer consumes a single split. The row-group pass adds no storage reads and needs no change to the SST, manifest, SQL, wire protocol or physical operators.

## Motivation

Consider a recent SST with eight row groups, each covering a different range of series over the same interval. A second SST overwrites one sample in group 4 (zero-based). The two files overlap. Counting the first file in full would count the old version too, so the [file-level proof][aggr] leaves both files to the scanner. Only group 4 can contain the old version. The other seven groups can contribute their row counts if the keys are unique, every row is a Put and the query covers them.

Now add a disjoint historical SST. The existing split counts the historical rows and still scans the recent pair. Returning immediately at that point loses the entire opportunity to skip those seven groups. Both contributions can coexist in one plan.

A time predicate gives a second use case. A query window can cut the first and last groups of an SST but fully cover groups in between. Ordinary pruning skips groups outside the window. For a count, groups proved to be entirely inside it can also avoid reading data pages.

## Scope

Start with the [existing count hint][hint] for an ungrouped row count, including `COUNT(ts)` on the non-null time index. Require `experimental_metadata_aggr`, a row-count-only hint and permission to split. The first implementation targets non-append Parquet regions with dense primary keys, `LastRow`, a default-policy sequential scan, no selected memtable ranges and either no predicate or a conjunction of supported time-index comparisons.

Keep ordinary scan cardinality and [scan bounds][bounds] unchanged. Exclude key and field predicates, grouped or distinct aggregates, nullable-column counts, mixed aggregate requests, `LastNonNull`, append-mode scans, series scans, logical metric tables, partition filtering, imported or untrusted files, schema adaptation and explicit sequence or snapshot restrictions. The existing paths still handle these cases.

[File-level partial counts][partial] established how to combine a metadata count with a residual stream. This proposal is independent of [unordered scan support][unordered].

## Design

### 1. Keep the file-level result

Run the file-level proof on the read view captured by [ScanInput][input], with its existing visibility checks and footer-read budget. Reuse that view, including the original file indices, for the entire planning and scanning operation.

- If the whole count is exact, return it immediately.
- If the proof yields a split, retain its exact row count and refine only its remaining SSTs. The file-level proof has already established that the counted files cannot shadow rows in these sources.
- If classification succeeded but no file contributed a count, start with zero and the sources the ordinary scan would read. A failed integrity or eligibility check cannot authorize refinement.

Keep the original result intact until the entire refinement succeeds. A missing decoded footer, a budget overrun, unusable evidence or no additional countable groups leaves the original split unchanged, including its exact count and residual indices. Without an existing split, fall back to the ordinary scan. An error invalidating the file-level proof still follows the original error or fallback path.

### 2. Bound the additional work

1. Check residual file identities and declared group counts. Require at least one multi-group file. The prototype permits at most 32 residual files and 512 groups in total. For `F` files and `G` groups, the proposed proof needs at most `G × (F − 1)` comparisons, bounded here by 15,872. Use checked arithmetic throughout.
2. Pin all required [already-decoded footers][decoded] before walking any groups. The file-level pass can populate the decoded cache as it does today. The additional pass never decodes a compact entry, fetches a footer from storage or refreshes the read view. Reconcile each footer's group count with its manifest entry.
3. Sum the lengths of the raw group key endpoints before copying or mapping keys or recomputing file key bounds for this pass. Stop above 1 MiB in the prototype. These limits are experimental and introduce no public setting.

### 3. Compare each candidate group with the other residual files

Verify each file's identity, schema, primary-key encoding, time unit, manifest and footer bounds, physical row count and the sum of its group row counts. Require trusted deduplication provenance and the [writer marker][marker]. Check the physical types, exactness and null counts of the required statistics. Map complete key endpoints through the read view's primary-key mapper so file and group bounds use the same ordering.

A group contributes its physical row count only when all three conditions hold.

1. Its inclusive time interval satisfies the scan range and every query conjunct. A pruning predicate alone cannot prove full coverage.
2. The [internal operation column][puts] proves that every row is a Put.
3. For **each other residual SST**, the group's inclusive time range or primary-key range is disjoint from the verified whole-file range. Equality at an endpoint counts as overlap. An SST containing deletes or partially matching the query can still block a group in another file.

Keep uncertain overlaps in the residual. The proof skips the group's own file because trusted deduplication establishes uniqueness across its groups. Adjacent groups can share a series and intersect in time, so treating them as independent files in the [overlap sweep][sweep] loses valid counts.

### 4. Carry the exclusions with the split

Add the proven group counts to the whole-file contribution with checked arithmetic. Store that sum in one [StatisticsSplitPlan][aggr]. Retain the original file indices and a file-scoped set of counted group ordinals for each partially counted SST. Remove fully counted files through the existing remapping. Leave whole-scan folding on its current path. The prototype keeps the original plan if refinement would leave no residual source.

Install exclusions only when [the optimizer consumes the split][rule]. Before consumption the original scanner must still produce every row. Build a separate [residual scanner][seq] with the original read view and remap existing ranges without re-grouping sources. After regular pruning and before building data readers, subtract counted ordinals from the file's [RowGroupSelection][selection]. This handles both explicit ordinals and a wildcard range that reads all groups. Each retained group keeps its original row selection.

Preserve the original time bounds and deduplication groups even if a file disappears from the middle of a range. Rebuilding the ranges could separate two versions of a key across partitions. Clear whole-scan exact statistics on the residual. Disable range-result reuse and return unknown time-range fingerprints for a masked residual unless the cache key represents the exclusions. Discard unconsumed splits after accepting a dynamic filter or narrowing the range set, and withhold them while the caller distinguishes partition ranges. Consume the state once.

### Correctness

The original split separates complete files from the residual. Within the residual, file-local uniqueness rules out a second version in the same SST. A version with the same primary key and timestamp in another SST would intersect both of its whole-file ranges, contradicting condition 3. There is no selected mutable source. Every counted row is a Put satisfying the predicate. Removing these rows cannot expose an older version or hide a later one.

For example, an independent historical file contributes 65,536 rows. Seven groups of 8,192 rows in the recent file contribute 57,344 more. The scanner reads the remaining 8,192 records and the one-row overwrite, emitting 8,192 visible rows after deduplication. The split contributes 122,880 rows and the final count is 131,072. Replacing the overwrite with a delete leaves the split unchanged and reduces the final count to 131,071. The split count must never be published as the cardinality of the whole scan.

## Prototype evidence

The experiments used the [RFC baseline](https://github.com/GreptimeTeam/greptimedb/tree/03cda27f6641b4fdb2e7136f6437f008fc70a4f7) and local prototypes. All measurements used Cargo dev builds on an Apple M4 Max with 48 GiB of memory, macOS, a standalone instance and local filesystem storage. The prototype code is separate from this RFC.

### Mixed historical and recent files

The comparison used three implementations.

- **A** is the original whole-file path at `03cda27f`.
- **B** compares groups with other files, but returns as soon as there is a whole-file split.
- **C** is the proposed v1. It applies the group × file proof to the remaining sources even when a whole-file contribution exists.

Each table starts with 65,536 rows in eight groups of 8,192. For row number `n`, the key is `(host = n % 4096, ts = T + n ms)`. A second flush creates one overlapping SST. The five workloads use separate tables.

| Second flush | Rows written | Effect on visible rows |
| --- | ---: | --- |
| Overwrite | 1 Put at the existing key (2048, T + 2048 ms) | Replaces one value |
| Late arrival | 1 Put at the missing key (2048, T + 2049 ms) | Adds one row inside the existing time range |
| Backfill | 512 Puts across hosts 1984 through 2111, spanning two groups | Replaces 256 values and adds 256 rows |
| Delete | 1 delete at (2048, T + 2048 ms) | Removes one row |
| Wide control | 2 Puts overwriting the first and last keys in one flush | The new file's bounds intersect all eight groups |

For the backfill, each host `h` receives four Puts. Their millisecond offsets from `T` are `h`, `h + 4096`, `h + 8193` and `h + 12289`. The first two overwrite existing keys. The last two fill gaps.

For each workload we copied the closed database and added one or four disjoint historical files, each with 65,536 rows from an earlier day. The recent pair kept the same file IDs and SHA-256 across history sizes. All three builds reopened the same files. We timed unfiltered `SELECT COUNT(*)` queries and verified the visible count and value sum against a key-level model using a separate scan with `SUM(v)`.

One HTTP client ran 20 warm queries per workload and build in each of three rounds, rotating the order A–B–C, B–C–A and C–A–B. The SST metadata cache was 128 MB. Page, vector, selector, range-result, prefilter and write caches were off. SST rows are physical `num_sst_rows` from a separate `EXPLAIN ANALYZE VERBOSE`. Bytes are per-query OpenDAL filesystem read deltas, including reads served by the OS cache.

The table compares the original path and the new proof for scan work. With zero historical files B read the same rows and bytes as C. With one or four it read the same rows and bytes as A. The last two columns show end-to-end latency for all three builds.

| Second flush | Historical SSTs | Whole-file rows | SST rows A → C | Read bytes A → C | HTTP p50 A / B / C (ms) | HTTP p95 A / B / C (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Overwrite | 0 | 0 | 65,537 → 8,193 | 14,702 → 1,983 | 50.07 / 12.62 / 12.36 | 52.06 / 14.98 / 13.57 |
| Overwrite | 1 | 65,536 | 65,537 → 8,193 | 14,702 → 1,983 | 50.12 / 49.86 / 13.33 | 53.28 / 51.20 / 14.38 |
| Overwrite | 4 | 262,144 | 65,537 → 8,193 | 14,702 → 1,983 | 49.99 / 50.41 / 12.99 | 52.54 / 54.13 / 13.89 |
| Late arrival | 0 | 0 | 65,537 → 8,193 | 14,702 → 1,983 | 50.20 / 12.05 / 12.23 | 54.96 / 13.61 / 13.31 |
| Late arrival | 1 | 65,536 | 65,537 → 8,193 | 14,702 → 1,983 | 50.92 / 50.74 / 12.74 | 52.52 / 56.25 / 14.19 |
| Late arrival | 4 | 262,144 | 65,537 → 8,193 | 14,702 → 1,983 | 50.63 / 50.37 / 12.44 | 59.56 / 53.38 / 12.93 |
| Backfill | 0 | 0 | 66,048 → 16,896 | 15,369 → 4,467 | 55.10 / 24.28 / 22.90 | 60.14 / 26.19 / 23.74 |
| Backfill | 1 | 65,536 | 66,048 → 16,896 | 15,369 → 4,467 | 54.97 / 54.93 / 23.14 | 60.19 / 59.62 / 25.16 |
| Backfill | 4 | 262,144 | 66,048 → 16,896 | 15,369 → 4,467 | 54.92 / 54.89 / 22.95 | 57.34 / 59.09 / 24.51 |
| Delete | 0 | 0 | 65,537 → 8,193 | 14,702 → 1,983 | 49.82 / 12.11 / 12.27 | 51.64 / 13.41 / 13.05 |
| Delete | 1 | 65,536 | 65,537 → 8,193 | 14,702 → 1,983 | 50.01 / 49.46 / 12.95 | 51.12 / 51.24 / 13.53 |
| Delete | 4 | 262,144 | 65,537 → 8,193 | 14,702 → 1,983 | 50.96 / 50.52 / 12.68 | 55.39 / 54.42 / 14.11 |
| Wide control | 0 | 0 | 65,538 → 65,538 | 14,724 → 14,724 | 50.68 / 52.10 / 51.00 | 53.57 / 58.52 / 51.95 |
| Wide control | 1 | 65,536 | 65,538 → 65,538 | 14,724 → 14,724 | 51.34 / 52.26 / 51.24 | 55.36 / 56.87 / 58.25 |
| Wide control | 4 | 262,144 | 65,538 → 65,538 | 14,724 → 14,724 | 50.87 / 50.92 / 51.13 | 52.14 / 55.87 / 54.82 |

With one or four historical files, C still skipped seven groups for the overwrite, late arrival and delete, and six for the backfill. The historical files contributed 65,536 or 262,144 rows in all three plans. The recent pair required two reads for a single change and three for the backfill, down from nine. In the wide control every plan still read all nine groups. These layouts exercise specific overlap patterns and do not estimate production hit rates.

### Why group × file first

In the [proof comparison](https://github.com/GreptimeTeam/greptimedb/pull/11486#discussion_r5011300482), both approaches skipped seven groups for the isolated overwrite and delete. Group × group also found gaps hidden inside the bounds of two deliberately interleaved 128-group files. It skipped another 252 groups (105,840 bytes) at 0.71 ms more median planning time than group × file. With two 256-group files, however, the earlier prototype rejected 65,536 pairs at its 32,768-pair cap. Group × file needed only 512 comparisons. Defer pairwise refinement until representative workloads establish the frequency and value of those gaps.

In a separate [fully overlapping control](https://github.com/GreptimeTeam/greptimedb/pull/11486#discussion_r5011797486), neither approach saved reads. At 181 groups per file, the earlier group × file pass added 0.83 ms to median planning with decoded footers and 7.92 ms when it decoded compact entries. With seven compact entries followed by a miss, it paid for seven decodes before falling back. This motivates checking the entire decoded set before processing keys. The original file-level pass retains its own cache behavior.

In the same experiment, increasing encoded string keys from 11 to 1,163 bytes raised the median planning increment for group × file from 1.06 to 7.33 ms with decoded footers. The comparison loop stayed below 0.06 ms at the median. [Dense key validation][dense] does extra work in debug builds. Release measurements are needed to choose a production budget.

<details>
<summary>Earlier experiments with pairwise checks and shared timestamps</summary>

The following measurements predate v1. The pairwise prototype compared groups across files and returned early on an existing whole-file split. Its read and timing results are included for comparison.

#### Shared timestamps

Start with 4,096 hosts reporting on the same 17 hourly ticks. Flush the 69,632 rows into one SST with at most 8,192 rows per group. Each case uses a fresh copy of the workload and one additional flush. All counts matched an ordinary scan with a value checksum. The runs kept the SST metadata cache at 128 MB and disabled page, vector, selector, range-result and prefilter caches. Reads and bytes are per-query deltas of the OpenDAL filesystem counters over three warm queries. They include reads served by the operating system cache. SST rows are the sum of `num_sst_rows` in a separate `EXPLAIN ANALYZE VERBOSE` run.

| Second flush | Visible rows | SST rows, baseline → prototype | Reads | Bytes |
| --- | ---: | ---: | ---: | ---: |
| Delete all 17 samples of one host | 69,615 | 69,649 → 8,209 | 10 → 2 | 16,428 → 2,119 |
| Delete 16 adjacent hosts | 69,360 | 69,904 → 8,464 | 10 → 2 | 16,587 → 2,278 |
| Overwrite those 272 samples | 69,632 | 69,904 → 8,464 | 10 → 2 | 16,587 → 2,278 |
| Delete one tick for all hosts | 65,536 | 73,728 → 73,728 | 10 → 10 | 26,780 → 26,780 |
| Delete four ticks for all hosts | 53,248 | 86,016 → 86,016 | 11 → 11 | 36,127 → 36,127 |

A first prototype reused the existing overlap sweep as if each group were a file. It saved no reads in any of these five cases. The first two groups cover hosts `[0, 481]` and `[481, 963]`, and their time ranges intersect. A series can straddle two groups even though the writer proves each full key occurs at most once. Comparing only different files fixed this loss. Disabling the metadata cache or the existing metadata aggregation setting made the new path fall back in all five cases.

#### Boundaries and selectivity

A second fixture uses one timestamp per inserted row and `host = number % 4096` unless specified otherwise. We ran the baseline (A) and the earlier pairwise prototype (P) in A–P–P–A order over identical SSTs. All 27 cases matched their expected counts. The refinement reduced both scanned rows and bytes in 14 cases and left both unchanged in 13. The cases include deliberate fallback controls, so this ratio does not estimate production coverage. Selected cases follow.

| Scenario | Baseline SST rows | Refined SST rows | Baseline → refined bytes |
| --- | ---: | ---: | ---: |
| One delete in 819,200 rows, 8,192 hosts, 102,400 rows per group | 819,201 | 102,401 | 45,694 → 5,857 |
| Same deletion with 820,201 rows and a short tail | 820,202 | 102,401 | 65,718 → 8,197 |
| Two endpoint deletes in one flush, 65,536 base rows | 65,538 | 65,538 | 14,723 → 14,723 |
| Same two deletes in separate flushes | 65,538 | 16,386 | 14,868 → 3,966 |
| One delete retained after strict window compaction | 65,536 | 8,192 | 14,547 → 1,828 |
| Time window cutting two groups of a single series | 49,088 | 16,320 | 1,524 → 508 |
| Same window with interleaved series | 49,088 | 49,088 | 15,747 → 15,747 |

For the last two cases the SST row counter reflects rows after time filtering. The difference in bytes provides a separate check on work avoided. This earlier prototype stopped at a whole-file split and left the overlapping pair unchanged when one disjoint SST was added.

A pair of deletes for hosts 0 and 4,095 in the same group has a bounding interval spanning every host in the base file. Storing those same deletes in two separate SSTs gives two point bounds. This control isolates the effect of metadata precision. Extra flushes have their own cost.

#### What the I/O numbers leave open

A second run reversed the order to P–A–A–P. One local HTTP client timed 30 warm queries per case per process, giving 60 samples per build per case. These are all five cases in that run.

| Scenario | Baseline median | Prototype median | Baseline p95 | Prototype p95 |
| --- | ---: | ---: | ---: | ---: |
| One delete in 819,200 rows | 162.50 ms | 25.87 ms | 178.61 ms | 28.42 ms |
| One delete in 65,536 rows | 48.20 ms | 11.23 ms | 51.96 ms | 12.79 ms |
| One delete in each of eight groups | 49.10 ms | 48.85 ms | 52.37 ms | 52.08 ms |
| One delete retained after strict window compaction | 6.92 ms | 6.91 ms | 8.44 ms | 8.20 ms |
| Time window cutting two groups of a single series | 7.71 ms | 7.84 ms | 9.69 ms | 8.48 ms |

The largest gains came from avoiding a merge of overlapping sources. After strict window compaction, reads fell from eight to one with little change in median latency. The single-series time window had a slightly higher median. A release build and representative object-store workloads are needed to decide when the extra planning work pays off.

</details>

### Minimal reproduction

Run this on fresh standalone instances with and without the prototype. The third flush creates a disjoint historical file. The scan with `SUM(v)` also warms the metadata cache.

```sql
CREATE TABLE rg_samples (
  host INT, ts TIMESTAMP TIME INDEX, v BIGINT, PRIMARY KEY (host)
) ENGINE=mito WITH (
  'max_row_group_row_count'='8192',
  'compaction.type'='twcs',
  'compaction.twcs.time_window'='24h',
  'compaction.twcs.active_window.trigger_file_num'='64',
  'compaction.twcs.inactive_window.trigger_file_num'='64'
);

INSERT INTO rg_samples
SELECT CAST(number % 4096 AS INT), 1704067200000 + number, number
FROM numbers LIMIT 65536;
ADMIN FLUSH_TABLE('rg_samples');

INSERT INTO rg_samples VALUES (2048, 1704067202048, 900000);
ADMIN FLUSH_TABLE('rg_samples');

INSERT INTO rg_samples
SELECT CAST(number % 4096 AS INT), 1703980800000 + number, number
FROM numbers LIMIT 65536;
ADMIN FLUSH_TABLE('rg_samples');

SELECT COUNT(*), SUM(v) FROM rg_samples;
SELECT COUNT(*) FROM rg_samples;
EXPLAIN ANALYZE VERBOSE SELECT COUNT(*) FROM rg_samples;
```

All three builds returned 131,072 rows and a value sum of 4,295,799,712. All showed `PartialStatAggrExec` and a residual `SeqScan`. Check `num_sst_rows` to distinguish the plans. A and B scanned 65,537 records and C scanned 8,193. The file summary can still report the original file sizes.

## Validation and rollout

The v1 prototype was checked against a key-level model at 228 query points across three deterministic histories. They include overwrites, deletes, reinsertion, a mutable memtable, SSTs with short tails, strict window compaction, and reopening. Both `COUNT(*)` and `COUNT(ts)` matched at each point. Another 195 checks covered 13 time windows on each of the 15 mixed-history layouts, including empty windows and adjacent timestamps. Counts and value sums matched the reference model. Standalone and distributed SQL tests also matched the baseline on mixed historical and recent SSTs, a short-tail table and a partitioned control. The following checks should be retained or added before production use.

1. Compare every count to a plain scan with the same predicate. Cover a key at a group edge, repeated updates and deletes, reinsertion, all-delete and mixed groups, single-row files and a short tail. Include data sets where a group boundary cuts a series. Verify that two rows with the same series and timestamp in different SSTs stay together in the residual.
2. Verify that an unconsumed hint scans the full data, a split is consumed once, and a residual never offers its own split or an exact whole-scan count. Reuse the [residual deduplication regression][dedup-test]. Exercise dynamic filters, partition distinction, reordered and narrowed ranges, reset, and reopening after compaction.
3. After verifying a whole-file split, evict a residual footer or leave only its compact entry. Check that the split still carries its original count and file indices, with no extra decode or storage read by the refinement. Exercise missing or stale counts and bounds, truncated keys, untrusted markers, sequence fences, mixed schemas and every budget limit. A fallback must produce exactly the pre-existing plan and answer.
4. The existing metadata aggregation gate defaults to on. Evaluate default rollout of the new proof separately. Before default rollout, repeat the localized change, strict-window and no-savings controls in release mode on object storage. Match the SST layout and cache state. Report planning and end-to-end p50 and p95, memory, remote requests and bytes separately from scanned rows.

## Alternatives and open questions

- **Compaction.** A regular merge can restore a whole-file answer when it can safely discard a tombstone. An occasional count should not force a rewrite. Strict window compaction can also leave a tombstone inside an otherwise deduplicated SST. This design changes no compaction policy.
- **Read just the operation column.** With a trusted, isolated, deduplicated file, counting the puts in mixed groups may be cheaper than executing a residual merge. This still requires a reader and cannot by itself resolve cross-file versions. It is a separate optimization.
- **Group × group.** Finer bounds can help when files hide gaps. Measure their frequency and the extra groups skipped before adding a second proof.
- **Work limits.** How often do all needed decoded footers coexist? Which limits on file count, groups and encoded bytes keep the cost acceptable when no reads are saved?

## References

- [Existing Mito scan cardinality contract](2026-12-01-mito-scan-cardinality-estimation.md)
- [Metadata COUNT](https://github.com/GreptimeTeam/greptimedb/pull/9891), [partial counts][partial], [default-on metadata aggregation](https://github.com/GreptimeTeam/greptimedb/pull/10889)
- [Lethe](https://doi.org/10.1145/3318464.3389757) motivated the experiments on localized deletes. The counting proof here uses the current Parquet layout.

[aggr]: ../../src/mito2/src/read/scan_region/aggr.rs
[hint]: ../../src/query/src/optimizer/scan_hint.rs
[bounds]: ../../src/mito2/src/read/scan_region/bounds.rs
[partial]: https://github.com/GreptimeTeam/greptimedb/pull/10140
[unordered]: https://github.com/GreptimeTeam/greptimedb/pull/11242
[decoded]: https://github.com/GreptimeTeam/greptimedb/blob/03cda27f6641b4fdb2e7136f6437f008fc70a4f7/src/mito2/src/cache.rs#L1436-L1455
[dense]: https://github.com/GreptimeTeam/greptimedb/blob/03cda27f6641b4fdb2e7136f6437f008fc70a4f7/src/mito-codec/src/row_converter/dense.rs#L501-L537
[input]: ../../src/mito2/src/read/scan_region.rs
[marker]: https://github.com/GreptimeTeam/greptimedb/blob/03cda27f6641b4fdb2e7136f6437f008fc70a4f7/src/mito2/src/sst/parquet/metadata.rs#L229-L240
[puts]: https://github.com/GreptimeTeam/greptimedb/blob/03cda27f6641b4fdb2e7136f6437f008fc70a4f7/src/mito2/src/sst/parquet/metadata.rs#L201-L227
[sweep]: ../../src/mito2/src/read/scan_region/aggr/overlap.rs
[rule]: https://github.com/GreptimeTeam/greptimedb/blob/03cda27f6641b4fdb2e7136f6437f008fc70a4f7/src/table/src/table/scan/partial_stat_aggr.rs#L408-L446
[seq]: https://github.com/GreptimeTeam/greptimedb/blob/03cda27f6641b4fdb2e7136f6437f008fc70a4f7/src/mito2/src/read/seq_scan.rs#L136-L172
[selection]: https://github.com/GreptimeTeam/greptimedb/blob/03cda27f6641b4fdb2e7136f6437f008fc70a4f7/src/mito2/src/sst/parquet/row_selection.rs#L438-L450
[dedup-test]: https://github.com/GreptimeTeam/greptimedb/blob/03cda27f6641b4fdb2e7136f6437f008fc70a4f7/src/mito2/src/engine/metadata_aggr_test.rs#L549-L621
