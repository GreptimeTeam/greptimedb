---
Feature Name: Native Fulltext Index
Tracking Issue: TBD
Date: 2026-12-17
Author: "Dennis Zhuang <killme2008@gmail.com>"
---

# Summary

Replace the Tantivy fulltext backend with a native inverted index that stores, for each term, the row ids in an SST that contain it. The index uses the tokenizer and term semantics of `matches_term`, so for supported terms it returns the matching rows instead of candidates. For files that a query covers completely, `COUNT(*)` with such a predicate is computed from the postings without reading data pages. Bloom remains the default fulltext backend. The native index is selected with `backend = 'inverted'`; `'tantivy'` becomes an alias for it, and the Tantivy dependency is removed. Rolling back to v1.2 stays supported.

# Motivation

GreptimeDB has two fulltext backends. Bloom is the default. It is small, cheap to build, and skips row ranges that cannot contain a term. Tantivy is opt-in. It builds a Lucene-style index per SST, and the rows it returns are evaluated again by the predicate.

Tantivy's analyzers and the `matches` function use different rules, so a query can return different rows depending on whether a file has a Tantivy index. GreptimeTeam/greptimedb#10111 reports this. On a 15-row sample, one predicate returned 3, 4, or 6 rows depending on file layout and compaction state, while the unindexed table returned 6.

For the same reason, the Tantivy result is only a set of candidates. Every candidate row is read and evaluated again, and the index cannot answer `COUNT(*)` by itself. Counting rows that contain a term over a time range is a common log query, and it always reads data pages.

Tantivy also brings its own directory abstraction, segment model, and merge policy, and about ten crates. Mito bridges its storage, cache, and memory accounting into Tantivy instead of reusing the code it has for the inverted index and Bloom.

An index that stores exact row ids per term answers a count directly and limits a row fetch to the matching rows.

# Goals

- For a supported predicate, the index result equals the row-by-row result in every file.
- Index-only `COUNT(*)` for fulltext predicates over files the query fully covers.
- Remove the Tantivy dependency. Query results change only as described in [Query semantics](#query-semantics).
- Index build memory does not grow with file size.

# Non-Goals

- Changing the default backend. Bloom remains the default because it is much smaller.
- Relevance scoring, ranking, or language-specific analyzers such as stemming or dictionary-based Chinese segmentation.
- Answering phrase queries without a recheck. See [Future Work](#future-work).
- Persisted pre-aggregation or term statistics. Counts come from the postings.

# Proposal

## Architecture

```
            write path                                   read path
  SST rows ──► tokenizer ──► term → row ids    query ──► planner: is the predicate exact
                 (same as       (bounded              │   for this file?
                  Bloom and      buffer, spilled)       ├─ yes: row ids from postings
                  matches_term)        │                │     COUNT(*) → cardinality
                                       ▼                │     row fetch → selection
                         Puffin blob per column         └─ no: existing path (prune + recheck)
```

The native index is one Puffin blob per indexed column per SST, stored next to the Bloom and inverted index blobs. Mito builds it in the same index creation pass as the other indexes, during flush, compaction, and background index builds, and reads it through the same Puffin reader and index cache.

The planner decides per file. A file with a native index is answered from the postings. Files without one and memtables take the existing path. One query can read both kinds of files.

## Query semantics

The index and the planner work with one primitive, `matches_term(column, term)`. The tokenizer emits each maximal run of ASCII alphanumerics or of other alphanumerics as a token, and emits each pair of adjacent characters in a Han run. The Bloom backend uses the same tokenizer. For the terms the planner accepts, a row is in a term's postings if and only if `matches_term` is true for that row.

Case-insensitive search is written `matches_term(lower(column), term)`. The index lowercases the whole row before tokenizing, as DataFusion's `lower` does. Lowercasing each token separately gives different tokens for characters such as `İ` and `K` (U+212A).

`matches(column, query)` becomes query-string syntax for the same primitive. Each leaf term expands to `matches_term(lower(column), lower(term))`, and `AND`, `OR`, and `NOT` are kept. `matches` no longer has its own evaluation rule, so some of its results change, as #10111 requested. Its deprecation is withdrawn.

A predicate is exact only when every leaf is a whole token: lowercase ASCII alphanumerics, or exactly two Han characters. Other terms, such as single Han characters, longer Han words, mixed-script terms, and `LIKE` patterns, use the postings to prune, and the rows are evaluated again. `NOT` also needs the column's non-null rows, so that `NULL` rows are not counted.

## Postings

A posting is a list of row ids within the SST. A term dictionary (an FST) points to compressed posting frames. A frequent term has its own frame, a Roaring bitmap. Rare terms share compressed blocks, so each rare term does not pay for a frame of its own. Every frame has a checksum, and the reader rejects unknown versions and row ids beyond the file.

The writer collects terms in a hash map. When the map reaches a memory budget, the writer sorts it and writes a segment, as Lucene sorts its in-memory postings at flush. Encoded segments go to an intermediate file as soon as they are written. Build memory is the budget plus the segment directories, independent of the index size.

The frame layout is decided in the implementing change and versioned by the blob type.

## Index-only COUNT

For `SELECT count(*) FROM t WHERE <fulltext predicate> AND <time range>`, the scan decides per SST:

- If the table is append-only, the time range covers the whole file, and the predicate is exact for the file, the file contributes the cardinality of its posting expression. No data page is read.
- Otherwise, the file is scanned and filtered.

Partial counts are summed like other partial aggregates, including across datanodes. Tables with deduplication or deletes, memtables, files that the time range cuts, and `count(column)` take the normal path, so results are the same with or without the index.

## Backend name and compatibility

`backend = 'inverted'` selects the native index, and `backend = 'tantivy'` is an alias for it. Column metadata keeps storing the existing `tantivy` value for both names, so v1.2 can still open the table schema after a rollback.

Rollback to v1.2 is supported. The native index uses its own Puffin blob type, and v1.2 ignores blobs it does not know. When v1.2 finds no Tantivy blob for a column, it skips index pruning and filters the rows, so it returns the same rows as a v1.2 table without the index. `matches` is evaluated with the v1.2 rule. Queries on these columns are slower on v1.2 until compaction rewrites the files.

The version that adds the native reader also writes it. Existing Tantivy blobs are ignored after the upgrade. Those files are scanned and filtered until compaction rewrites them with native postings.

Columns configured with `backend = 'bloom'` or without a backend don't change. In the Bloom backend, `analyzer = 'Chinese'` tokenizes the same way as `'English'`. The native backend does the same.

## Worked example

An application log table with one fulltext column:

```sql
CREATE TABLE app_logs (
  ts TIMESTAMP TIME INDEX,
  service STRING,
  message STRING FULLTEXT INDEX WITH (backend = 'inverted')
) WITH (append_mode = 'true');

SELECT count(*) FROM app_logs
WHERE matches_term(lower(message), 'error')
  AND ts >= '2026-12-01' AND ts < '2026-12-08';
```

`error` is a lowercase ASCII term, so the predicate is exact. Each file inside the week contributes the cardinality of its `error` postings, read through the index cache. Files that cross a range boundary and the memtable are scanned and filtered. The result equals the result without the index.

A prototype was measured on 10 million log rows with two indexed text columns in 20 SSTs. The table uses the 34 queries whose results matched the unindexed table on both sides. A cold query is the first query after a restart with engine caches cleared. The cold baseline drifted between runs, so cold numbers show direction, not a ratio.

| Query group | v1.2.1 with Tantivy | Native |
|---|---:|---:|
| Index-only `COUNT` (15), hot | 665 ms | 31 ms |
| Other `COUNT` (10), hot | 411 ms | 397 ms |
| Row fetch (8), hot | 120 ms | 103 ms |
| All 34, cold | 16,172 ms | 1,541 ms |

Index-only counting accounts for about 96% of the hot-query saving. Queries that still read rows gain little, because the index reduces the rows read, not the cost of filtering a row.

# Benefits and Drawbacks

Benefits:

- The index, the planner, and row evaluation use the same definition of a term match, so an index never changes a result.
- Counts over covered files read no data pages. Over the 34 queries in the [Worked example](#worked-example), object storage GETs fell from 9,117 to 3,170.
- The Tantivy crates, the directory bridge, and the separate cache and memory accounting are removed. The native index uses Puffin, the index cache, intermediate files, and the tokenizer that Bloom already uses.
- Writes are faster than with Tantivy. In a SQL insert-and-flush test, throughput rose 20% and server CPU fell 17%.

Drawbacks:

- Postings are much larger than a Bloom filter. On a 64-million-row application log, the native index was 46% of the Parquet size, and Bloom was 2.5%. Bloom therefore remains the default, and the native index is configured per column.
- Large compactions build large indexes. Spilling limits the posting buffer, but the term directories and concurrent builds still need a global memory budget, as Bloom has.
- Only whole tokens are exact. Substrings, single Han characters, and phrases are evaluated again, and users need to write `matches_term(lower(col), ...)` to get the exact path.
- `matches` results change where the old rule disagreed with term semantics. Queries that rely on substring matching need `LIKE`.
- After a rollback to v1.2, queries on native-indexed columns scan the column until the files are rewritten.

# Implementation Plan

1. Fix the semantics in tests first: `matches_term`, `matches`, `NULL`, case, Unicode, and Han terms, checked against unindexed results across old files, mixed files, memtables, and compaction.
2. Add the native reader, writer, and cache with per-file fallback, and the `inverted` backend name. Add a compatibility test that rolls back to v1.2 and checks that it opens the tables and returns its unindexed results.
3. Remove the Tantivy writer, reader, and dependency.
4. Add index-only `COUNT` behind the per-file exactness checks, with distributed partial counts and row-level tests.

# Alternatives

Keep Tantivy and change its semantics. Tantivy can use our tokenizer, and its document ids can map to row ids. The index would then be exact, but every SST would still carry a second storage, segment, and merge model, bridged into Puffin and the cache. Exactness needs only the postings, which are a small part of Tantivy.

Use Bloom only. Bloom tells whether a range of rows may contain a term. It can't be exact and can't count, so every count still reads the data.

Store term counts instead of postings. A per-file table of term counts is smaller and answers a single-term `COUNT`. An early prototype did this. Counts can't combine terms with `AND` or `NOT`, can't narrow a row fetch, and are dropped when they exceed their budget. Postings give counts as cardinalities and serve the other queries as well.

Store positions by default. With positions, phrase queries can skip the recheck. A prototype answered the tested phrases exactly, but the index grew by 15% to 31% and build time by 19%. Positions are better left as a per-column option, decided separately.

# Open Questions

- With positions, should Han terms of other lengths become exact?

# Future Work

- Optional per-column positions for exact phrase queries.
- `GROUP BY` over fulltext predicates that reads only the grouping columns of matching rows.
- Counting over files cut by the time range, reading only the time column of matching rows.
- Choosing between Bloom and the native index from data and query history.

# References

- GreptimeTeam/greptimedb#10111: `matches` returns different rows depending on the index.
- Lucene `IndexWriter` and the FST term dictionary: https://lucene.apache.org/core/
- Roaring bitmaps: Lemire et al., "Consistently faster and smaller compressed bitmaps with Roaring", Software: Practice and Experience, 2016.
