---
Feature Name: Native Fulltext Index
Tracking Issue: TBD
Date: 2026-12-17
Author: "Dennis Zhuang <killme2008@gmail.com>"
---

# Summary

Replace the Tantivy fulltext backend with a native inverted index that stores, for each term, the exact set of row ids in an SST. The index uses the same tokenizer and the same term semantics as `matches_term`, so it can answer a predicate exactly instead of only pruning. Exact postings also make index-only aggregation possible: `COUNT(*)` with fulltext predicates over fully covered files is answered from the postings without reading any data page. Bloom stays the default fulltext backend. The native index replaces Tantivy wherever Tantivy is configured today, and the Tantivy dependency is removed.

# Motivation

GreptimeDB has two fulltext backends. Bloom is the default: it is small and cheap to build, and it skips row ranges that cannot contain a term. Tantivy is opt-in: it builds a Lucene-style index per SST and is used to prune rows before the predicate is evaluated again.

Tantivy does not fit how GreptimeDB evaluates fulltext predicates.

- **Results depend on the index.** Tantivy tokenizes with its own analyzers, while `matches` evaluates a different rule on the rows. The same query can return different rows depending on whether a file has a Tantivy index, which is the inconsistency reported in GreptimeTeam/greptimedb#10111. On a 15-row sample, one predicate returned 3, 4 or 6 rows depending on file layout and compaction state; the unindexed table returned 6.
- **It cannot answer queries on its own.** Because its terms do not match the query semantics, every candidate row must be re-read and re-evaluated. An index that is only a filter cannot answer `COUNT(*)`, which is the most common query shape on logs.
- **It is a large, foreign subsystem.** Tantivy brings its own directory abstraction, segment model, merge policy, and roughly ten crates into the build. Storage, caching and memory accounting must be bridged into it rather than reusing what mito already has for the inverted index and Bloom.

Most log queries ask how many rows mention a term, or fetch a few such rows, over a time range. An index whose postings are exact row ids answers the first directly and narrows the second to the matching rows.

# Goals

- An exact fulltext index: for a supported predicate, the index result equals the row-by-row result, for every file.
- Index-only `COUNT(*)` for fulltext predicates over files the query fully covers.
- Removing the Tantivy dependency without changing the results of existing queries beyond the semantic fixes stated here.
- Bounded build memory, independent of file size.

# Non-Goals

- Changing the default backend. Bloom stays the default because it is much smaller.
- Relevance scoring, ranking, or language-specific analyzers such as stemming or dictionary-based Chinese segmentation.
- Phrase queries answered without a recheck. Positions are possible future work; see below.
- Persistent pre-aggregation or materialized term statistics. Counts are derived from the postings.

# Proposal

## Architecture

```
            write path                                   read path
  SST rows ──► tokenizer ──► term → row ids    query ──► planner: is the predicate exact
                 (same as       (bounded              │   for this file?
                  Bloom and      buffer, spilled)       ├─ yes: row ids from postings
                  matches_term)        │                │     COUNT(*) → cardinality
                                       ▼                │     row fetch → selection
                         Puffin blob per column         └─ no: today's path (prune + recheck)
```

The native index is one Puffin blob per indexed column per SST, next to the Bloom and inverted index blobs that mito already writes. It is built in the same index creation pass, during flush, compaction and background index builds, and it is read through the same Puffin and index cache machinery.

Every decision is made per file. A file with a native index answers exactly; a file without one, an older file, or a memtable takes the existing path. A query can mix both kinds of files.

## Query semantics

`matches_term(column, term)` is the only primitive the index and the planner need to understand. The tokenizer emits maximal runs of ASCII alphanumerics and of other alphanumerics, and Han runs as overlapping character pairs. It is already shared with the Bloom backend, so a term is in a row's postings exactly when `matches_term` is true for that row, for the term shapes the planner accepts.

Case-insensitive search is `matches_term(lower(column), term)`. The index tokenizes the lowercased row as a whole, the same way DataFusion's `lower` produces it, because lowercasing token by token differs on characters such as `İ` and `K` (U+212A).

`matches(column, query)` becomes a query-string syntax over the same primitive: each leaf term expands to `matches_term(lower(column), lower(term))`, and `AND`, `OR` and `NOT` are kept. It no longer has its own evaluation rule. This changes some `matches` results, as #10111 requested, and its deprecation is withdrawn.

The planner treats a predicate as exact only when every leaf is a term the tokenizer would produce whole: lowercase ASCII alphanumerics today, plus Han terms of exactly two characters. Other terms, such as single Han characters, longer Han words, terms with mixed scripts, and `LIKE` patterns, still use the postings to prune, and the rows are rechecked. Negation needs the column's non-null rows so that `NULL` stays out of `NOT`.

## Postings

Postings are row ids within the SST, stored as a term dictionary (an FST) over compressed posting blocks. Frequent terms are stored as Roaring bitmaps; rare terms share compressed blocks so that the dictionary does not dominate the blob. Each frame is checksummed, and the reader rejects unknown versions and out-of-range rows.

The writer collects terms in a hash map, sorts them only when a memory budget is reached, and writes a sorted segment, the way Lucene sorts at flush time. Encoded segments are spilled to an intermediate file as they are produced. Build memory is bounded by the budget plus the segment directories, not by the size of the index.

The exact frame layout is settled in the implementing change and versioned by the blob type. It is not fixed by this RFC.

## Index-only COUNT

For `SELECT count(*) FROM t WHERE <fulltext predicate> AND <time range>`, the scan decides per SST:

- If the table is append-only, the time range covers the whole file, and the predicate is exact for the file, the file contributes the cardinality of its posting expression. No data page is read.
- Otherwise the file is scanned and filtered as today.

Partial counts are summed like any other partial aggregate, including across datanodes. Tables with deduplication or deletes, memtables, files cut by the time range, and `count(column)` all keep the normal path, so the optimization never changes a result.

## Compatibility and rollout

The native index uses a new Puffin blob type. Older versions ignore unknown blobs, so they can open a file written with it, but they scan the column and evaluate `matches` with the old rule. After a rollback, a query could then return different rows than before the upgrade. Readers must therefore ship before writers:

1. Version N reads native postings and keeps writing Tantivy where it is configured.
2. A later version writes native postings for columns configured with `backend = 'tantivy'`, once every version it can roll back to reads them, and drops the Tantivy dependency. Existing Tantivy blobs are then ignored; those files are scanned and filtered until compaction rewrites them with native postings.

Columns configured with `backend = 'bloom'` or no backend are unaffected. The `analyzer = 'Chinese'` option already tokenizes the same way as `'English'` in the Bloom backend, and it does the same in the native one.

## Worked example

An application log table with one fulltext column:

```sql
CREATE TABLE app_logs (
  ts TIMESTAMP TIME INDEX,
  service STRING,
  message STRING FULLTEXT INDEX WITH (backend = 'tantivy')
) WITH (append_mode = 'true');

SELECT count(*) FROM app_logs
WHERE matches_term(lower(message), 'error')
  AND ts >= '2026-12-01' AND ts < '2026-12-08';
```

`error` is a lowercase ASCII term, so the predicate is exact. Files that lie inside the week contribute the cardinality of their `error` postings, read from the index cache. Files that straddle a range boundary, and the memtable, are scanned and filtered. The result equals the unindexed result.

A prototype was measured on 10 million log rows with two indexed text columns in 20 SSTs, using the 34 queries whose results matched the unindexed table on both sides. Cold numbers are first queries after a restart with engine caches cleared; the baseline drifted between runs, so they show direction, not a ratio.

| Query group | v1.2.1 with Tantivy | Native |
|---|---:|---:|
| Index-only `COUNT` (15), hot | 665 ms | 31 ms |
| Other `COUNT` (10), hot | 411 ms | 397 ms |
| Row fetch (8), hot | 120 ms | 103 ms |
| All 34, cold | 16,172 ms | 1,541 ms |

About 96% of the hot-query saving comes from index-only counting. Queries that still read rows gain little, which is the expected shape: the index changes how much is read, not how fast a row is filtered.

# Benefits and Drawbacks

Benefits:

- **One semantics.** The index, the planner and row evaluation agree on what a term match is, so the presence of an index never changes a result.
- **Queries answered by the index.** Counting over logs stops depending on data size. Object storage requests fall with it: 9,117 → 3,170 GETs over the 34 queries above.
- **Less to own.** The Tantivy crates, its directory bridge, and its separate cache and memory accounting go away. The native index reuses Puffin, the index cache, intermediate files and the tokenizer that Bloom already uses.
- **Faster writes than Tantivy.** In the same SQL insert-and-flush test, throughput rose 20% and server CPU fell 17%.

Drawbacks:

- **Size.** Exact postings are much larger than a Bloom filter. On a 64-million-row application log, the native index was 46% of the Parquet size, against 2.5% for Bloom. This is why Bloom stays the default and the native index is opt-in per column.
- **Compaction memory.** Large compactions build large indexes. Spilling bounds the posting buffer, but the term directories and concurrent builds still need a global memory budget, as Bloom has.
- **Limited exactness.** Only whole tokenizer terms are exact. Substrings, single Han characters, and phrases are rechecked, and users must know that `matches_term(lower(col), ...)` is the fast form.
- **A semantic change.** `matches` results change where the old rule disagreed with term semantics. Users relying on substring behavior must use `LIKE`.
- **A two-version rollout.** The write switch waits one release after the read support ships.

# Implementation Plan

1. Fix the semantics in tests first: `matches_term`, `matches`, `NULL`, case, Unicode and Han terms, checked against unindexed results across old files, mixed files, memtables, compaction, and rollback.
2. Ship the native reader and its cache, with per-file fallback, while still writing Tantivy.
3. Switch columns configured with `backend = 'tantivy'` to write native postings with a bounded writer, then remove the Tantivy writer and dependency.
4. Add index-only `COUNT` behind the per-file exactness checks, with distributed partial counts and row-level tests.

# Alternatives

**Keep Tantivy and fix its semantics.** Tantivy's tokenizer could be replaced with ours, and its doc ids mapped to row ids. The index would then be exact, but GreptimeDB would still own a second storage, segment and merge model inside every SST, bridged into Puffin and the cache. The native postings needed for exactness are a small part of Tantivy; the rest is what we would be maintaining for nothing.

**Use Bloom only.** Bloom answers "may contain" per range of rows. It cannot be made exact and cannot count. Keeping only Bloom leaves every log count proportional to the data scanned.

**Store term counts instead of postings.** A per-file table of term counts is smaller and answers single-term `COUNT`, and an early prototype did this. It cannot combine terms with `AND` or `NOT`, cannot narrow a row fetch, and must be dropped when its budget overflows. Postings give counts by cardinality and serve every other query too.

**Store positions by default.** Positions would let phrase queries skip the recheck. A prototype showed exact phrase answers, but the index grew by 15% to 31% and build time by 19%. Phrase queries are rare enough that this should be an opt-in per column, decided separately.

# Open Questions

- Should the native index get its own backend name, such as `backend = 'inverted'`, with `'tantivy'` kept as an alias, or should `'tantivy'` simply mean the native index from now on?
- Which rollback floor do we commit to before the write switch, and how is it enforced?
- Should Han terms of other lengths become exact once positions exist, or stay rechecked?

# Future Work

- Optional per-column positions for exact phrase queries.
- `GROUP BY` over fulltext predicates that reads only the grouping columns of matching rows.
- Counting over files cut by the time range, reading only the time column of matching rows.
- Choosing between Bloom and the native index from data and query history.

# References

- GreptimeTeam/greptimedb#10111: `matches` returns different rows depending on the index.
- Lucene `IndexWriter` and the FST term dictionary: https://lucene.apache.org/core/
- Roaring bitmaps: Lemire et al., "Consistently faster and smaller compressed bitmaps with Roaring", Software: Practice and Experience, 2016.
