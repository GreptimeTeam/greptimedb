---
Feature Name: Row-group metadata counts for Mito
Tracking Issue: https://github.com/GreptimeTeam/greptimedb/issues/8126
Date: 2026-12-21
Author: "@Aumnertic"
---

# Count independent Parquet row groups in Mito

## Summary

For a scalar `COUNT(*)`, count a Parquet row group from its footer when Mito can prove that every row in the group contributes exactly once. Pass the count to the existing partial aggregate and let the scanner read the rest. The proposal is local to Mito. It needs no new SST metadata, manifest fields, SQL syntax, wire protocol, or physical operator.

## Motivation

A single late write can change the cost of counting an entire file. Consider an SST with eight row groups. Each contains a different range of series over the same interval. A second SST contains one deletion for a series in group 4 (zero-based). The two files overlap. Counting the first file from its footer would count a deleted row, so the [current file-level proof][aggr] leaves both files to the scanner.

Only group 4 can contain the previous version. The other seven groups can contribute their row counts without reading their data pages if their keys are unique, all their rows are puts, and the query covers them. An overwrite of an existing sample raises the same question, even when neither file contains deletes.

A time predicate gives a second use case. A window may cut both ends of one SST and fully cover several groups inside it. Ordinary pruning skips groups outside the window. For a count, we can also skip the data pages of groups proved to be entirely inside it. This is useful when groups cover short intervals. A file ordered by series may instead have every group span the full query window.

## Scope

Start with the [existing count hint][hint] for an ungrouped row count, including `COUNT(ts)` on the non-null time index. Try the refinement only when file-level preparation returns neither an exact answer nor a whole-file split. Recheck eligibility before attempting a finer proof. Failure to compute a file-level answer does not establish eligibility.

The first implementation targets ordinary non-append Parquet regions with dense primary keys, `LastRow`, a default-policy sequential scan, no selected memtable ranges, and either no predicate or a conjunction of supported time-index comparisons. Keep ordinary scan cardinality and [scan bounds][bounds] unchanged. Exclude key and field predicates, grouped or distinct aggregates, nullable-column counts, mixed aggregate requests, `LastNonNull`, append-mode scans, series scans, logical metric tables, partition filtering, imported or untrusted files, schema adaptation and explicit sequence or snapshot restrictions. The existing paths still handle these cases.

[File-level partial counts][partial] established how to combine a metadata count with a residual stream. [Unordered scan support][unordered] extends that path to another scanner. This proposal changes the unit of proof inside a sequential scan. It can be evaluated independently of the unordered scan work.

## Design

### 1. Bound the work before opening any readers

Use the read view captured by [ScanInput][input]. Keep the existing request, visibility and aggregate checks. Require `experimental_metadata_aggr`, an exact row-count-only hint, and permission to split. The original file-level pass keeps its current footer-read budget. A failed integrity check invalidates the proof at either granularity. The additional pass can use resident metadata only. A missing footer returns the existing plan without a storage read for the refinement. A compact in-memory footer can still cost CPU to decode.

Check the file count and declared group counts before decoding. Require at least one multi-group SST. Stop again at the actual footer count. The prototype uses 32 files and 512 groups as experimental upper limits per region scan. Decoding compact metadata and checking long keys can dominate the savings on small scans. Production limits should account for those costs before materializing the footers. A cap or validation failure abandons the entire refinement. No public tuning option is proposed.

### 2. Build the proof on the pinned sources

For each retained file, reconcile its identity, schema, primary-key encoding, time unit, manifest and footer bounds, physical row count, and the sum and number of row groups. A missing or mismatched group count makes this file unsuitable for an ordinal-based split. Require the engine's trusted deduplication provenance and [writer marker][marker] before using file-local uniqueness. A marker alone says nothing about other SSTs.

For every group, record the SST identity, physical row-group ordinal, actual row count and inclusive time and primary-key bounds. Check the physical types, exactness, units and null counts of required statistics. Map complete encoded key endpoints through the read view's primary-key mapper. Require every time comparison to be understood. In particular, a permissive pruning predicate cannot prove that every row satisfies a query. Use checked integer arithmetic throughout.

Every group participates in the overlap check, including groups that contain deletes or only partially match the filter. A group contributes its row count only if all of the following hold.

1. Its full inclusive time interval satisfies the scan range and every query conjunct.
2. The [internal operation column][puts] proves that every physical row is a put.
3. No group from another source could share a primary key **and** a timestamp with it. Equality at either endpoint counts as intersection.

Compare groups **across files**. Inside a trusted, deduplicated file the writer has already established uniqueness across all its groups. Adjacent groups can still share a series and have intersecting time bounds. Feeding them to the existing [overlap sweep][sweep] as independent files loses most of the benefit when a row group ends partway through a series.

For a small number of files a bounded pairwise check is simple. For file group counts `g_i`, the number of candidate pairs is `sum(i < j, g_i * g_j)`. Count pairs with checked arithmetic before comparing rectangles and stop if the budget is exceeded. The prototype caps this at 32,768 pairs and limits the raw group key endpoints to 1 MiB in total. Mark **both** participants of an intersection as residual. A peer can block an otherwise eligible group even when the peer itself is disqualified. Space is linear in the number of groups plus the key material. A future sweep that tracks distinct file identities could support larger scans if measurements justify the complexity.

### 3. Carry the exclusions with the split

Keep the exact count and a file-scoped set of counted group ordinals in [StatisticsSplitPlan][aggr]. A file with no remaining groups can be removed by the existing file remapping. A partially counted file retains its original identity and ordinals. Return the original plan when nothing is proved. Keep whole-scan folding on its current path.

Install exclusions only when [the optimizer consumes the split][rule]. Before consumption the original scanner must still produce every row. Build a separate [residual scanner][seq] with the original read view and remap existing ranges without re-grouping sources. After regular pruning and before building data readers, subtract counted ordinals from the file's [RowGroupSelection][selection]. This handles both explicit ordinals and a wildcard range that reads all groups. Each retained group keeps its original row selection. A fully excluded group is never submitted to the decoder.

Preserve the original time bounds and deduplication groups even if a file disappears from the middle of a range. Rebuilding the ranges could separate two versions of a key across partitions. Clear whole-scan exact statistics on the residual. Disable range-result reuse and return unknown time-range fingerprints for a masked residual unless the cache key represents the exclusions. Discard unconsumed splits after accepting a dynamic filter or narrowing the range set, and withhold them while the caller distinguishes partition ranges. Consume the state once.

### Correctness

Take any row in a counted group. File-local uniqueness rules out a second version in the same file. If another source contained a version with the same logical key and timestamp, the two inclusive rectangles would intersect, contradicting the eligibility test. There is no selected mutable source. All counted rows are puts and satisfy the predicate. Removing these rows cannot expose an older version or hide a later one in the residual. The two contributions are disjoint and exhaustive.

For a group of 8,192 rows containing a key deleted in a separate one-row SST, the residual reads 8,193 physical records and emits 8,191 visible rows. Seven other clean groups contribute 57,344 rows. The final count is 65,535. The split count must never be published as the cardinality of the entire scan.

## Prototype evidence

The baseline was commit [03cda27f](https://github.com/GreptimeTeam/greptimedb/tree/03cda27f6641b4fdb2e7136f6437f008fc70a4f7). The baseline and both local prototype variants used the Cargo dev profile on an Apple M4 Max with 48 GiB of memory, macOS, and local filesystem storage. Each comparison reused the same SSTs and checked the visible file list and file checksums after restart. The tables report synthetic workloads on a standalone instance. The prototype code is separate from this RFC.

### Shared timestamps

Start with 4,096 hosts reporting on the same 17 hourly ticks. Flush the 69,632 rows into one SST with at most 8,192 rows per group. Each case uses a fresh copy of the workload and one additional flush. All counts matched an ordinary scan with a value checksum. The runs kept the SST metadata cache at 128 MB and disabled page, vector, selector, range-result and prefilter caches. Reads and bytes are per-query deltas of the OpenDAL filesystem counters over three warm queries. They include reads served by the operating system cache. SST rows are the sum of `num_sst_rows` in a separate `EXPLAIN ANALYZE VERBOSE` run.

| Second flush | Visible rows | SST rows, baseline → prototype | Reads | Bytes |
| --- | ---: | ---: | ---: | ---: |
| Delete all 17 samples of one host | 69,615 | 69,649 → 8,209 | 10 → 2 | 16,428 → 2,119 |
| Delete 16 adjacent hosts | 69,360 | 69,904 → 8,464 | 10 → 2 | 16,587 → 2,278 |
| Overwrite those 272 samples | 69,632 | 69,904 → 8,464 | 10 → 2 | 16,587 → 2,278 |
| Delete one tick for all hosts | 65,536 | 73,728 → 73,728 | 10 → 10 | 26,780 → 26,780 |
| Delete four ticks for all hosts | 53,248 | 86,016 → 86,016 | 11 → 11 | 36,127 → 36,127 |

A first prototype reused the existing overlap sweep as if each group were a file. It saved no reads in any of these five cases. The first two groups cover hosts `[0, 481]` and `[481, 963]`, and their time ranges intersect. A series can straddle two groups even though the writer proves each full key occurs at most once. Comparing only different files fixed this loss. Disabling the metadata cache or the existing metadata aggregation setting made the new path fall back in all five cases.

### Boundaries and selectivity

A second fixture uses one timestamp per inserted row and `host = number % 4096` unless specified otherwise. We ran the baseline (A) and the cross-file prototype (B) in A–B–B–A order over identical SSTs. All 27 cases matched their expected counts. The refinement reduced both scanned rows and bytes in 14 cases and left both unchanged in 13. The cases include deliberate fallback controls, so this ratio does not estimate production coverage. Selected cases follow.

| Scenario | Baseline SST rows | Refined SST rows | Baseline → refined bytes |
| --- | ---: | ---: | ---: |
| One delete in 819,200 rows, 8,192 hosts, 102,400 rows per group | 819,201 | 102,401 | 45,694 → 5,857 |
| Same deletion with 820,201 rows and a short tail | 820,202 | 102,401 | 65,718 → 8,197 |
| Two endpoint deletes in one flush, 65,536 base rows | 65,538 | 65,538 | 14,723 → 14,723 |
| Same two deletes in separate flushes | 65,538 | 16,386 | 14,868 → 3,966 |
| One delete retained after strict window compaction | 65,536 | 8,192 | 14,547 → 1,828 |
| Time window cutting two groups of a single series | 49,088 | 16,320 | 1,524 → 508 |
| Same window with interleaved series | 49,088 | 49,088 | 15,747 → 15,747 |

For the last two cases the SST row counter reflects rows after time filtering. The difference in bytes provides a separate check on work avoided. One additional disjoint SST caused the current whole-file split to win, leaving the overlapping pair unchanged. That is a deliberate limit of the prototype.

A pair of deletes for hosts 0 and 4,095 in the same group has a bounding interval spanning every host in the base file. Storing those same deletes in two separate SSTs gives two point bounds. This control isolates the effect of metadata precision. Extra flushes have their own cost.

### What the I/O numbers leave open

A second run reversed the order to B–A–A–B. One local HTTP client timed 30 warm queries per case per process, giving 60 samples per build per case. These are all five cases in that run.

| Scenario | Baseline median | Prototype median | Baseline p95 | Prototype p95 |
| --- | ---: | ---: | ---: | ---: |
| One delete in 819,200 rows | 162.50 ms | 25.87 ms | 178.61 ms | 28.42 ms |
| One delete in 65,536 rows | 48.20 ms | 11.23 ms | 51.96 ms | 12.79 ms |
| One delete in each of eight groups | 49.10 ms | 48.85 ms | 52.37 ms | 52.08 ms |
| One delete retained after strict window compaction | 6.92 ms | 6.91 ms | 8.44 ms | 8.20 ms |
| Time window cutting two groups of a single series | 7.71 ms | 7.84 ms | 9.69 ms | 8.48 ms |

The largest gains came from avoiding a merge of overlapping sources. After strict window compaction, reads fell from eight to one with little change in median latency. The single-series time window had a slightly higher median. A release build and representative object-store workloads are needed to decide when the extra planning work pays off.

### Minimal reproduction

Run the following SQL on a fresh standalone to reproduce the baseline. Repeat it on a fresh instance with the refinement to compare plans. The first count warms the SST metadata cache. A file containing all series with a shared timestamp at every tick exercises the boundary between adjacent groups.

```sql
CREATE TABLE rg_samples (
  host INT,
  ts TIMESTAMP TIME INDEX,
  v BIGINT,
  PRIMARY KEY(host)
) ENGINE=mito WITH (
  'max_row_group_row_count'='8192',
  'compaction.type'='twcs',
  'compaction.twcs.time_window'='24h',
  'compaction.twcs.active_window.trigger_file_num'='64'
);

INSERT INTO rg_samples
SELECT number % 4096,
       1704067200000 + CAST(floor(number / 4096) AS BIGINT) * 3600000,
       number
FROM numbers LIMIT 69632;
ADMIN FLUSH_TABLE('rg_samples');
DELETE FROM rg_samples WHERE host = 2000;
ADMIN FLUSH_TABLE('rg_samples');

SELECT COUNT(*), SUM(v) FROM rg_samples;
SELECT COUNT(*) FROM rg_samples;
EXPLAIN ANALYZE VERBOSE SELECT COUNT(*) FROM rg_samples;
```

Expect 69,615 visible rows and a sum of 2,423,681,840. The refined plan should contain `PartialStatAggrExec` and a residual `SeqScan`. The file summary can still list both files at full size. Use the per-partition scan metrics and storage reads to verify the reduction.

## Validation and rollout

The prototype was checked against a key-level model at 228 query points across three deterministic histories. They include overwrites, deletes, reinsertion, a mutable memtable, SSTs with short tails, strict window compaction, and reopening. Both `COUNT(*)` and `COUNT(ts)` matched at each point. Standalone and distributed SQL tests also matched the baseline on a short-tail table and a partitioned control. The following checks should be retained or added before production use.

1. Compare every count to a plain scan with the same predicate. Cover a key at a group edge, repeated updates and deletes, reinsertion, all-delete and mixed groups, single-row files and a short tail. Include data sets where a group boundary cuts a series. Verify that two rows with the same series and timestamp in different SSTs stay together in the residual.
2. Verify that an unconsumed hint scans the full data, a split is consumed once, and a residual never offers its own split or an exact whole-scan count. Reuse the [residual deduplication regression][dedup-test]. Exercise dynamic filters, partition distinction, reordered and narrowed ranges, reset, and reopening after compaction.
3. Remove a cached footer and assert zero additional data-store requests during refinement. Exercise missing or stale counts and bounds, truncated keys, untrusted markers, sequence fences, mixed schemas and every budget limit. A fallback must produce exactly the pre-existing plan and answer.
4. Keep the optimization under the metadata aggregation gate. Validate standalone and distributed plans with and without the refinement, including a mix of fully exact, partially exact and unoptimized regions. Check memory and remote reads before enabling the refinement by default.

## Alternatives and open questions

- **Compaction.** A regular merge can restore a whole-file answer when it can safely discard a tombstone. An occasional count should not force a rewrite. Strict window compaction can also leave a tombstone inside an otherwise deduplicated SST. This design changes no compaction policy.
- **Read just the operation column.** With a trusted, isolated, deduplicated file, counting the puts in mixed groups may be cheaper than executing a residual merge. This still requires a reader and cannot by itself resolve cross-file versions. It is a separate optimization.
- **Refine an existing file-level split.** A fully covered historical file and an overlapping pair of recent files can coexist. In the initial scope, the historical file still supplies its existing metadata count and the pair is scanned. Can we profitably refine only the remaining component without rechecking every other footer?
- **Determine the useful budget.** Measure the fraction of count queries that reach this pass, the distribution of candidate group pairs and the bytes skipped on actual workloads. Compare a decoded-only policy against permitting compact-footer decodes. If additional planning overhead outweighs reduced reads for a workload, skip the refinement there.

## References

- [Existing Mito scan cardinality contract](2026-12-01-mito-scan-cardinality-estimation.md)
- [Metadata COUNT](https://github.com/GreptimeTeam/greptimedb/pull/9891), [partial counts][partial], [default-on metadata aggregation](https://github.com/GreptimeTeam/greptimedb/pull/10889)
- [Lethe](https://doi.org/10.1145/3318464.3389757) motivated the experiments on localized deletes. The counting proof here uses the current Parquet layout.

[aggr]: ../../src/mito2/src/read/scan_region/aggr.rs
[hint]: ../../src/query/src/optimizer/scan_hint.rs
[bounds]: ../../src/mito2/src/read/scan_region/bounds.rs
[partial]: https://github.com/GreptimeTeam/greptimedb/pull/10140
[unordered]: https://github.com/GreptimeTeam/greptimedb/pull/11242
[input]: ../../src/mito2/src/read/scan_region.rs
[marker]: ../../src/mito2/src/sst/parquet/metadata.rs#L229-L240
[puts]: ../../src/mito2/src/sst/parquet/metadata.rs#L201-L227
[sweep]: ../../src/mito2/src/read/scan_region/aggr/overlap.rs
[rule]: ../../src/table/src/table/scan/partial_stat_aggr.rs#L408-L445
[seq]: ../../src/mito2/src/read/seq_scan.rs#L136-L172
[selection]: ../../src/mito2/src/sst/parquet/row_selection.rs#L438-L448
[dedup-test]: ../../src/mito2/src/engine/metadata_aggr_test.rs#L550-L619
