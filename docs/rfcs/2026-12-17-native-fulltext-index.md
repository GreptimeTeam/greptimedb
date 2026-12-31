---
Feature Name: Native Fulltext Index
Tracking Issue: https://github.com/GreptimeTeam/greptimedb/issues/11353
Date: 2026-12-17
Author: "Dennis Zhuang <killme2008@gmail.com>"
---

# Summary

Replace the Tantivy fulltext backend with a native inverted index that stores, for each term, the row ids in an SST that contain it. The index uses the tokenizer and term semantics of `matches_term`, so for supported terms it returns the matching rows instead of candidates. For files that a query covers completely, `COUNT(*)` with such a predicate is computed from the postings without reading data pages. Other queries read only the matching rows and skip the text column when they don't output it. A per-column `positions` option records term positions, so phrases are answered from the index as well. Bloom remains the default fulltext backend. The native index is selected with `backend = 'inverted'`; `'tantivy'` becomes an alias for it, and the Tantivy dependency is removed. Rolling back to v1.2 stays supported.

# Motivation

GreptimeDB has two fulltext backends. Bloom is the default. It is small, cheap to build, and skips row ranges that cannot contain a term. Tantivy is opt-in. It builds a Lucene-style index per SST, and the rows it returns are evaluated again by the predicate.

Tantivy tokenizes with its own analyzers, which differ from the rules of `matches_term` and `matches`. Its prefilter can therefore drop rows that the predicate would accept. On a 15-row sample, `matches_term(lower(body), '06')` returned 3, 4, or 6 rows on v1.2.1 depending on file layout and compaction state, while the unindexed table returned 6. `matches` has the same problem, reported in GreptimeTeam/greptimedb#10111.

Because the Tantivy result is only a set of candidates, every candidate row is read and evaluated again, and the index cannot answer `COUNT(*)` by itself. Counting rows that contain a term over a time range is a common log query, and it always reads data pages.

Tantivy also brings its own directory abstraction, segment model, and merge policy, and about ten crates. Mito bridges its storage, cache, and memory accounting into Tantivy instead of reusing the code it has for the inverted index and Bloom.

An index that stores exact row ids per term answers a count directly and limits a row fetch to the matching rows.

# Goals

- For a supported predicate, the index result equals the row-by-row result in every file.
- Index-only `COUNT(*)` for fulltext predicates over files the query fully covers.
- Reading only the matching rows when the postings decide a predicate, including `ORDER BY ts LIMIT n`.
- Remove the Tantivy dependency. Query results change only as described in [Query semantics](#query-semantics).
- Native index builds derive their term buffer budget from the per-file index memory threshold that Bloom uses.

# Non-Goals

- Changing the default backend. Bloom remains the default because it is much smaller.
- Relevance scoring, ranking, or language-specific analyzers such as stemming or dictionary-based Chinese segmentation.
- Exact single CJK characters, and exact phrases that start or end with a single CJK character. See [Open Questions](#open-questions).
- Persisted pre-aggregation or term statistics. Counts come from the postings.

# Proposal

## Architecture

```
            write path                                   read path
  SST rows ──► tokenizer ──► term → row ids    query ──► planner: is the predicate exact
                 (same as       (memory budget,       │   for this file?
                  Bloom and      spilled)               ├─ yes: row ids from postings
                  matches_term)        │                │     COUNT(*) → cardinality
                                       ▼                │     row fetch → selection
                         Puffin blob per column         └─ no: existing path (filter rows)
```

The native index is one Puffin blob per indexed column per SST, stored next to the Bloom and inverted index blobs. Mito builds it in the same index creation pass as the other indexes, during flush, compaction, and background index builds, and reads it through the same Puffin reader and index cache.

The planner decides per file. A file with a native index is answered from the postings when the predicate is exact for that file. Other files and memtables take the existing path. One query can read both kinds of files.

## Query semantics

The index and the planner work with one primitive, `matches_term(column, term)`. CJK characters (Han, kana, and Hangul) form one class. The tokenizer emits each maximal run of ASCII alphanumerics or of other non-CJK alphanumerics as a token, and emits each pair of adjacent characters in a CJK run. CJK text has no spaces between words, so a term with CJK characters matches as a substring: `matches_term('サーバーエラー', 'エラー')` is true. The Bloom backend uses the same tokenizer.

Case-insensitive search is written `matches_term(lower(column), term)`. The index lowercases the whole row before tokenizing, as DataFusion's `lower` does. Lowercasing each token separately gives different tokens for characters such as `İ` (U+0130) and `K` (U+212A, the Kelvin sign).

`matches(column, query)` keeps its query-string syntax: terms, quoted phrases, `AND`, `OR`, `+` for a required term, and `-` for an excluded term. Each term expands to `matches_term(lower(column), lower(term))`. `matches` no longer has its own evaluation rule, so some of its results change, as #10111 requested. Its deprecation is withdrawn.

A predicate is exact for a file only when all of these hold:

- The index and the predicate use the same case rule. A lowercased index serves `matches_term(lower(column), ...)`, not the case-sensitive form.
- Every term is a whole token: lowercase ASCII alphanumerics, or exactly two CJK characters. On a file with positions, a term can also be an ASCII phrase whose ends are alphanumeric, or a phrase that starts and ends with two CJK characters.
- Every row of the file is visible: the table has no deduplication or deletes.

A phrase matches where its words appear as consecutive tokens separated by the same text that `matches_term` sees. If the check would decode too many positions, or the file didn't record a separator of the phrase, the index leaves the phrase to the recheck instead of reporting it absent.

For other terms, the postings prune only where a posting is a necessary condition for a match, and the remaining rows are evaluated again. Otherwise the file is filtered row by row. A missing posting is not always proof of absence: a single CJK character such as `中` matches a row containing `中文`, whose postings hold only the pair `中文`.

For one file, the indexes give each predicate the exact set of rows where it is true, a superset of that set, or nothing. A predicate that no index serves, such as `LIKE '%timeout%'`, gets nothing, and so does a column whose blob is missing or rejected. Nothing is different from an exact empty set: it proves no absence. Results combine as follows:

- `AND` intersects the sets of the operands that have one. It gives nothing only if no operand has a set, and it is exact only if every operand is exact.
- `OR` takes the union only if every operand has a set, and otherwise gives nothing. It is exact only if every operand is exact.
- `NOT p` needs the rows where `p` is false: the visible rows minus those where `p` is true or `NULL`. The set of true rows alone is not enough. For example, if `a` is false and `b` is `NULL`, then `NOT (a AND b)` is true. The first version takes `NOT` only of exact term predicates with non-null literals on one column whose non-null rows are known, and within one column it computes `a AND NOT b` by removing the exact rows of `b` from those of `a`. Every other `NOT` gives nothing.

These rules bound what the index may claim. An implementation can accept fewer shapes. The filter is dropped for a file only when the whole predicate is exact there. Otherwise the set only narrows the rows that are evaluated again.

## Postings

A posting is the set of row ids within the SST that contain a term. The blob holds a term dictionary and posting frames for one column of one SST. Frames are checksummed, the blob type carries a version, and the reader rejects unknown versions and row ids beyond the file. A file whose blob is missing or rejected is filtered row by row.

The writer collects terms in memory. When it reaches its memory budget, it sorts the terms and writes a segment, as Lucene sorts its in-memory postings at flush. Encoded segments go to an intermediate file. Each native column gets a soft budget for its term buffer, derived from the index memory threshold that mito applies to one file's index build and split among the file's native columns, with a floor. The budget does not cover batches, segment directories, or the Bloom columns' own allowance, and concurrent builds are not bounded together. The segment directories stay in memory until the blob is finished and grow with the number of segments. If the distinct terms of a single row are estimated to need more than the budget, the column gets no native blob in that file, and the file is filtered row by row for that column. A partial blob is never written.

With `positions = 'true'`, the blob also records, for each occurrence, the token's ordinal in the row and the text up to the next token. Frequent words such as `error` and `code` have long position lists. The writer therefore also indexes adjacent pairs of frequent words in each segment, and the reader decides a two-word phrase over them from the pair term without reading positions. With positions, the term buffer gets half of the column budget and the pairs the other half. Positions are off by default and need the inverted backend and a case-insensitive column. Turning them on for a column marks its existing files as stale, and `ADMIN BUILD_INDEX` rebuilds them.

The encoding of dictionaries and frames is decided in the implementing change.

## Index-only COUNT

For `SELECT count(*) FROM t WHERE <fulltext predicate> AND <time range>`, the scan decides per SST:

- If the predicate is exact for the file, the file contributes the cardinality of its posting expression. No data page is read.
- Otherwise, the file is scanned and filtered.

A file is counted from the index when the table is append-only, the time range covers the whole file, the aggregate is `count(*)`, and the predicate is an `AND` of clauses on one column. Each clause is an `OR` of exact terms or phrases, and the predicate can exclude other terms. For a file that the time range cuts, and for counts with conditions on other columns, the scan reads the matching rows instead, with only the columns those conditions use. Scanned files and memtables evaluate the full predicate, and the count sums these disjoint sources. The accepted shapes can grow within the rules in [Query semantics](#query-semantics) without changing the blob format.

Partial counts are summed like other partial aggregates, including across datanodes.

## Reading matching rows

The postings also narrow scans that read rows. When a query outputs no column that the fulltext predicate reads, such as a projection or a `GROUP BY` over other columns, the scan splits into two parts. The proven part reads only the matching rows of files whose postings decide the predicate, without the text column. The residual part reads memtables and the other files with the original filter. Conditions on other columns are evaluated on the proven rows, and indexes on those columns narrow them further.

For `ORDER BY ts LIMIT n`, in either direction, a file reads the time index of its matching rows first and fetches the other columns only for rows that can be among the first `n`.

The split and the `ORDER BY` narrowing apply only to append-only tables. `EXPLAIN ANALYZE VERBOSE` reports how many files and rows the postings decided, and how many files they left undecided.

## Backend name and compatibility

`backend = 'inverted'` selects the native index, and `backend = 'tantivy'` is an alias for it. Column metadata keeps storing the existing `tantivy` value for both names, so v1.2 can still open the table schema after a rollback.

Rollback to v1.2 is supported. The native index uses its own Puffin blob type, and v1.2 ignores blobs it does not know. For a file that has native postings and no Tantivy blob, v1.2 skips index pruning for the column and filters the rows, so it returns the same rows as without an index. Files that still carry Tantivy blobs, and files that v1.2 writes after the rollback, keep the v1.2 behavior, including its Tantivy prefilter. A table that mixes both kinds of files therefore returns what v1.2 returns for each file. `matches` is evaluated with the v1.2 rule.

Positions and the CJK tokenization each use a newer version of the native blob. v1.2 ignores native blobs of every version, so a rollback reads tables written with positions. If v1.2 rewrites the table metadata, it drops the unknown `positions` option, which must then be set again after the next upgrade.

The CJK tokenization also gives Bloom a new blob version. The new version still reads the Bloom blobs that v1.3 writes, but probes them only with ASCII and Han terms, which both versions tokenize the same way. Other non-ASCII queries are not pruned on those files until compaction or `ADMIN BUILD_INDEX` rewrites them. Earlier releases, v1.2 and v1.3 included, don't read the new Bloom blobs and scan those files without pruning.

The version that adds the native reader also writes it. After the upgrade, existing Tantivy blobs are ignored: those files are filtered row by row until compaction or `ADMIN BUILD_INDEX` rewrites them with native postings.

`information_schema.statistics` reports the index type of these columns as `fulltext_inverted` instead of `fulltext_tantivy`.

Columns configured with `backend = 'bloom'` or without a backend keep using Bloom. In the Bloom backend, `analyzer = 'Chinese'` tokenizes the same way as `'English'`. The native backend does the same.

## Worked example

An append-only log table with one fulltext column:

```sql
CREATE TABLE app_logs (
  ts TIMESTAMP TIME INDEX,
  body STRING FULLTEXT INDEX WITH (backend = 'inverted')
) WITH (append_mode = 'true');

SELECT count(*) FROM app_logs
WHERE matches_term(lower(body), 'error')
  AND ts >= '2026-12-01' AND ts < '2026-12-08';
```

`error` is a lowercase ASCII term, so the predicate is exact. Each file inside the week contributes the cardinality of its `error` postings, read through the index cache. Files that cross a range boundary and the memtable are scanned and filtered. The result equals the result without the index.

A prototype was measured with this table shape: 10 million log rows in 20 SSTs. Of 44 queries, 10 returned different rows from the unindexed table on v1.2.1 and are excluded. Each number is the sum, over the queries in the group, of the median of four runs. A cold query is the first query after a restart with engine caches cleared. The cold baseline drifted between runs, so cold numbers show direction, not a ratio.

| Query group | v1.2.1 with Tantivy | Native |
|---|---:|---:|
| `COUNT`, file fully covered (15), hot | 665 ms | 31 ms |
| `COUNT`, some files covered (1), hot | 144 ms | 2.4 ms |
| Other `COUNT` (10), hot | 411 ms | 397 ms |
| Row fetch (8), hot | 120 ms | 103 ms |
| All 34, cold | 16,172 ms | 1,541 ms |

Index-only counting accounts for about 96% of the hot-query saving, 78.5% from the fully covered group alone.

# Benefits and Drawbacks

Benefits:

- The index, the planner, and row evaluation use the same definition of a term match, so an index never changes a result.
- Counts over covered files read no data pages. Over the cold runs of the 34 queries in the [Worked example](#worked-example), object storage GETs fell from 9,117 to 3,170.
- The Tantivy crates, the directory bridge, and the separate cache and memory accounting are removed. The native index uses Puffin, the index cache, intermediate files, and the tokenizer that Bloom already uses.

Drawbacks:

- Postings are much larger than a Bloom filter. On 64 million rows of a ten-column application log with a random request ID in each message, the native index was 46% of the Parquet size, and Bloom was 2.5%. Bloom therefore remains the default, and the native index is configured per column.
- Build memory has no total upper bound. The term budget is soft and per column, the segment directories grow with the number of segments, and concurrent builds are not bounded together. In one undisturbed run, the streaming prototype reached 3.05 GB peak process RSS while compacting the 64-million-row table.
- Index-only `COUNT` helps only files that lie inside the time range. How many files a query over the last few minutes covers depends on the flush and compaction layout. Files the range cuts, and counts with conditions on other columns, read the matching rows.
- Only whole tokens, and on columns with positions ASCII phrases and phrases with two CJK characters at each end, are exact. Substrings of non-CJK tokens, single CJK characters, and other phrases are evaluated again, and users need to write `matches_term(lower(col), ...)` to get the exact path.
- Positions grew the index by 15% to 31% and build time by 19% in a prototype, so they are off by default.
- `matches` results change where the old rule disagreed with term semantics. Queries that rely on substring matching need `LIKE`.
- Kana and Hangul terms in `matches_term` match as substrings, as Han terms already did, so they can match inside a longer word that they didn't match before.
- After a rollback to v1.2, queries on native-indexed columns scan the column until the files are rewritten.

# Implementation Plan

1. Fix the semantics in tests first: `matches_term`, `matches`, `NULL`, case, Unicode, and CJK terms, checked against unindexed results across old files, mixed files, memtables, and compaction.
2. Add the native reader, writer, and cache with per-file fallback, and the `inverted` backend name. Add compatibility tests for rollback to v1.2: files with only native postings return unindexed results, mixed tables keep the v1.2 behavior per file, and writes, compaction, and a second upgrade after the rollback behave the same.
3. Add index-only `COUNT` behind the per-file exactness checks, with distributed partial counts and row-level tests.
4. Remove the Tantivy writer, reader, and dependency.
5. Read the matching rows: skip the text column, narrow `ORDER BY ts LIMIT n`, accept `OR` and conditions on other columns, and count files the time range cuts.
6. Add the `positions` option with word pairs, then answer phrases from positions in counts, row reads, and `ORDER BY ts LIMIT n`.
7. Treat Han, kana, and Hangul as one CJK class in the tokenizer and `matches_term`, then answer CJK terms and phrases from postings.

Benchmarks compare the native index with Bloom, the default, as well as with Tantivy, and report cold and hot queries separately. Besides latency, they report bytes read from Parquet and from the index, decoded rows, and object storage requests. On the same data, SQL `INSERT` and flush keep at least the v1.2.1 throughput.

# Alternatives

Keep Tantivy and change its semantics. Tantivy can use our tokenizer, and its document ids can map to row ids. The index would then be exact, but every SST would still carry a second storage, segment, and merge model, bridged into Puffin and the cache. Exactness needs only the postings, which are a small part of Tantivy.

Use Bloom only. Bloom tells whether a range of rows may contain a term. It can't be exact and can't count, so every count still reads the data.

Store term counts instead of postings. A per-file table of term counts is smaller and answers a single-term `COUNT`. An early prototype did this. Counts can't combine terms with `AND` or exclusion, can't narrow a row fetch, and are dropped when they exceed their budget. Postings give counts as cardinalities and serve the other queries as well.

Store positions by default. With positions, phrase queries can skip the recheck. A prototype answered the tested phrases exactly, but the index grew by 15% to 31% and build time by 19%. Positions are therefore a per-column option, off by default.

# Open Questions

- Should single CJK characters, and phrases that start or end with one, become exact? A single CJK character needs the union of the postings of every pair that contains it.

# Future Work

- Combining the postings with exact results from other indexes, so that counts with a tag filter can skip data pages.
- `lower(column) LIKE '%p%'` for a lowercase ASCII alphanumeric `p`, answered as the union of the postings of dictionary terms that contain `p`.
- Choosing between Bloom and the native index from data and query history.

# References

- GreptimeTeam/greptimedb#10111: `matches` returns different rows depending on the index.
- Lucene `IndexWriter`, which buffers postings in memory and sorts terms at flush: https://lucene.apache.org/core/
