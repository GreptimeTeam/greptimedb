-- A regex predicate on a bloom fulltext column prunes row groups with the literal
-- tokens every match must contain as whole tokens.
--
-- The pattern keeps a repetition on purpose: `SimplifyExpressions` rewrites a literal
-- regex such as `code=alpha status` into `LIKE '%code=alpha status%'` before the scan,
-- so only a pattern like `code=alpha .+` reaches the regex path.
--
-- Each flush writes one SST of one row group, so the table holds two files: only the
-- first holds the token `alpha`.

CREATE TABLE ft_regex_pruning (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false')
);

INSERT INTO ft_regex_pruning VALUES (1, 'code=alpha status');

ADMIN flush_table('ft_regex_pruning');

INSERT INTO ft_regex_pruning VALUES (2, 'code=gamma status'), (3, 'code=beta status');

ADMIN flush_table('ft_regex_pruning');

-- The regex matches the first row only.
SELECT ts, msg FROM ft_regex_pruning WHERE msg ~ 'code=alpha .+' ORDER BY ts;

-- The index requires the token `alpha`, which the pattern's own `=` and ` ` bracket,
-- so the row group of the second file is dropped before it is read.
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE SeqScan:.*("filters":\s\[[^\]]*\]).*("rg_fulltext_filtered":\d+,\s"rows_fulltext_filtered":\d+).* SeqScan:_${1}_${2}
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT ts, msg FROM ft_regex_pruning WHERE msg ~ 'code=alpha .+';

DROP TABLE ft_regex_pruning;
