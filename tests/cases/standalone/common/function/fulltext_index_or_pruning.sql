-- A `backend = 'bloom'` full-text index must prune the row groups that hold none of
-- an `OR` chain's probes, and keep the ones that hold any of them. `rg_total` /
-- `rg_fulltext_filtered` / `rows_fulltext_filtered` in the plans below pin how many
-- row groups are read and pruned; the row sets pin what the queries return.
--
-- Follow-ups once they are merged: inverted-index `OR` pruning (PR #11088) and tag
-- `IN` pushdown (PR #11085).

-- The index samples the text every `granularity` rows, one segment each, and pruning
-- drops a row group only when none of the segments overlapping it can match. The
-- option defaults to 10240 rows, which is wider than this table's whole file, so a
-- single segment would cover every row group and nothing could be separated. The
-- fixture pins `granularity = '1'` to put one segment on every row of a two-row row
-- group. Production aligns 10240-row segments with 102400-row row groups, where
-- pruning resolves per row group.
--
-- One scan partition turns the metrics into a total over the table instead of a
-- per-partition slice, so the numbers do not depend on the host core count.
-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = '1';

CREATE TABLE ft_or_bloom (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false', granularity = '1')
) WITH ('max_row_group_row_count' = '2');

-- One flush writes one SST of three row groups: only rg0 holds `alpha`, only rg2
-- holds `beta`, and rg1 holds neither term.
INSERT INTO ft_or_bloom VALUES
    (1, 'alpha service ok'),
    (2, 'alpha worker ok'),
    (3, 'gamma delta ok'),
    (4, 'gamma epsilon ok'),
    (5, 'beta service ok'),
    (6, 'beta worker ok');

ADMIN flush_table('ft_or_bloom');

-- `OR` prunes only rg1: one of three row groups.
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE SeqScan:.*("filters":\s\[[^\]]*\]).*("file_summary":\s\{"files":\d+,"rows":\d+,"row_groups":\d+).*("rg_total":\d+).*("rg_fulltext_filtered":\d+,\s"rows_fulltext_filtered":\d+).* SeqScan:_${1}_${2}_${3}_${4}
-- SQLNESS REPLACE (metrics=.*) REDACTED
-- SQLNESS PROTOCOL MYSQL
EXPLAIN ANALYZE VERBOSE SELECT ts, msg FROM ft_or_bloom WHERE msg @@ 'alpha' OR msg @@ 'beta';

-- No row group holds both terms, so `AND` prunes all three.
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE SeqScan:.*("filters":\s\[[^\]]*\]).*("file_summary":\s\{"files":\d+,"rows":\d+,"row_groups":\d+).*("rg_total":\d+).*("rg_fulltext_filtered":\d+,\s"rows_fulltext_filtered":\d+).* SeqScan:_${1}_${2}_${3}_${4}
-- SQLNESS REPLACE (metrics=.*) REDACTED
-- SQLNESS PROTOCOL MYSQL
EXPLAIN ANALYZE VERBOSE SELECT ts, msg FROM ft_or_bloom WHERE msg @@ 'alpha' AND msg @@ 'beta';

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = '4';

SELECT ts, msg FROM ft_or_bloom WHERE matches_term(msg, 'alpha') OR matches_term(msg, 'beta') ORDER BY ts;

SELECT ts, msg FROM ft_or_bloom WHERE matches_term(msg, 'alpha') ORDER BY ts;

SELECT ts, msg FROM ft_or_bloom WHERE matches_term(msg, 'beta') ORDER BY ts;

DROP TABLE ft_or_bloom;

-- A branch of two probes needs every one of them, so a row group holding only
-- `connection` can never match the phrase `connection refused`.
CREATE TABLE ft_or_phrase_bloom (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false', granularity = '1')
) WITH ('max_row_group_row_count' = '2');

-- rg0 holds only `connection`, rg1 holds neither branch, rg2 holds the phrase and
-- `timeout`.
INSERT INTO ft_or_phrase_bloom VALUES
    (1, 'connection reset by peer'),
    (2, 'connection closed early'),
    (3, 'gamma delta ok'),
    (4, 'gamma epsilon ok'),
    (5, 'connection refused by upstream'),
    (6, 'gateway timeout');

ADMIN flush_table('ft_or_phrase_bloom');

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = '1';

-- The two-token branch prunes rg0 and the row group that holds neither branch, so two
-- of three row groups are pruned.
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE SeqScan:.*("filters":\s\[[^\]]*\]).*("file_summary":\s\{"files":\d+,"rows":\d+,"row_groups":\d+).*("rg_total":\d+).*("rg_fulltext_filtered":\d+,\s"rows_fulltext_filtered":\d+).* SeqScan:_${1}_${2}_${3}_${4}
-- SQLNESS REPLACE (metrics=.*) REDACTED
-- SQLNESS PROTOCOL MYSQL
EXPLAIN ANALYZE VERBOSE SELECT ts, msg FROM ft_or_phrase_bloom WHERE matches_term(msg, 'connection refused') OR matches_term(msg, 'timeout');

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = '4';

SELECT ts, msg FROM ft_or_phrase_bloom WHERE matches_term(msg, 'connection refused') OR matches_term(msg, 'timeout') ORDER BY ts;

DROP TABLE ft_or_phrase_bloom;
