-- Rows and counts of `matches_term` filters on a native full-text column must
-- equal those of the same table without an index. The indexed table holds a
-- file written before `msg` had an index, two indexed files and a memtable;
-- `msg2` is indexed from the start.
CREATE TABLE ft_sel_idx (
    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING, msg2 STRING FULLTEXT INDEX WITH (analyzer = 'English', case_sensitive = 'false', backend = 'inverted'), code INT
) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
ENGINE=mito WITH (append_mode = 'true');

CREATE TABLE ft_sel_plain (
    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING, msg2 STRING, code INT
) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
ENGINE=mito WITH (append_mode = 'true');

INSERT INTO ft_sel_idx VALUES ('a', 1000, 'error early', 'disk ok', 1), ('z', 1000, 'fine', 'disk full', 2), ('b', 1500, NULL, 'error', 3);

ADMIN FLUSH_TABLE('ft_sel_idx');

INSERT INTO ft_sel_plain VALUES ('a', 1000, 'error early', 'disk ok', 1), ('z', 1000, 'fine', 'disk full', 2), ('b', 1500, NULL, 'error', 3);

ADMIN FLUSH_TABLE('ft_sel_plain');

ALTER TABLE ft_sel_idx MODIFY COLUMN msg SET FULLTEXT INDEX WITH (analyzer = 'English', case_sensitive = 'false', backend = 'inverted');

INSERT INTO ft_sel_idx VALUES ('a', 2000, 'ERROR disk full', 'net', 4), ('a', 3000, NULL, NULL, 5), ('b', 2000, 'error: terror', 'disk', 6), ('z', 2000, 'Error retry disk', NULL, 7), ('z', 3000, 'warn disk', 'warn', 8), ('z', 3500, 'error', 'error disk', NULL);

ADMIN FLUSH_TABLE('ft_sel_idx');

INSERT INTO ft_sel_idx VALUES ('a', 4000, 'error disk', 'disk', 9), ('z', 4000, 'terror', NULL, 10), ('b', 4500, 'retry later', 'disk', 11);

INSERT INTO ft_sel_plain VALUES ('a', 2000, 'ERROR disk full', 'net', 4), ('a', 3000, NULL, NULL, 5), ('b', 2000, 'error: terror', 'disk', 6), ('z', 2000, 'Error retry disk', NULL, 7), ('z', 3000, 'warn disk', 'warn', 8), ('z', 3500, 'error', 'error disk', NULL);

ADMIN FLUSH_TABLE('ft_sel_plain');

INSERT INTO ft_sel_plain VALUES ('a', 4000, 'error disk', 'disk', 9), ('z', 4000, 'terror', NULL, 10), ('b', 4500, 'retry later', 'disk', 11);

-- Rows of one term.
SELECT host, ts, code FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') ORDER BY host, ts;

SELECT host, ts, code FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') ORDER BY host, ts;

-- Terms ORed on one column, with a negated term.
SELECT host, ts FROM ft_sel_idx WHERE (matches_term(lower(msg), 'warn') OR matches_term(lower(msg), 'retry')) AND NOT matches_term(lower(msg), 'disk') ORDER BY host, ts;

SELECT host, ts FROM ft_sel_plain WHERE (matches_term(lower(msg), 'warn') OR matches_term(lower(msg), 'retry')) AND NOT matches_term(lower(msg), 'disk') ORDER BY host, ts;

-- A term beside conditions on other columns.
SELECT host, ts, code FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') AND code > 4 AND host <> 'b' ORDER BY host, ts;

SELECT host, ts, code FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') AND code > 4 AND host <> 'b' ORDER BY host, ts;

-- A term ORed with a condition on another column.
SELECT host, ts FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') OR code = 3 ORDER BY host, ts;

SELECT host, ts FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') OR code = 3 ORDER BY host, ts;

-- Terms on two text columns, ANDed.
SELECT host, ts FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') AND matches_term(lower(msg2), 'disk') ORDER BY host, ts;

SELECT host, ts FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') AND matches_term(lower(msg2), 'disk') ORDER BY host, ts;

-- Terms on two text columns, ORed.
SELECT host, ts FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') OR matches_term(lower(msg2), 'disk') ORDER BY host, ts;

SELECT host, ts FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') OR matches_term(lower(msg2), 'disk') ORDER BY host, ts;

-- A negated term alone keeps no NULL text.
SELECT host, ts FROM ft_sel_idx WHERE NOT matches_term(lower(msg), 'error') ORDER BY host, ts;

SELECT host, ts FROM ft_sel_plain WHERE NOT matches_term(lower(msg), 'error') ORDER BY host, ts;

-- Counts of an OR and of a term in a time range.
SELECT count(*) FROM ft_sel_idx WHERE matches_term(lower(msg), 'warn') OR matches_term(lower(msg), 'terror');

SELECT count(*) FROM ft_sel_plain WHERE matches_term(lower(msg), 'warn') OR matches_term(lower(msg), 'terror');

SELECT count(*) FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') AND ts >= 2500;

SELECT count(*) FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') AND ts >= 2500;

-- Counts per host of an OR.
SELECT host, count(*) AS c FROM ft_sel_idx WHERE matches_term(lower(msg), 'disk') OR matches_term(lower(msg), 'retry') GROUP BY host ORDER BY host;

SELECT host, count(*) AS c FROM ft_sel_plain WHERE matches_term(lower(msg), 'disk') OR matches_term(lower(msg), 'retry') GROUP BY host ORDER BY host;

-- The latest rows of a term.
SELECT host, ts FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') ORDER BY ts DESC, host LIMIT 3;

SELECT host, ts FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') ORDER BY ts DESC, host LIMIT 3;

-- Rows of a term that read the text column.
SELECT host, msg FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') ORDER BY host, ts;

SELECT host, msg FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') ORDER BY host, ts;

-- Rows of a term under a limit without an order: counts of them, with an
-- offset, and all of them under a limit that keeps every row.
SELECT count(*) FROM (SELECT host, ts FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') AND code > 4 LIMIT 2 OFFSET 2);

SELECT count(*) FROM (SELECT host, ts FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') AND code > 4 LIMIT 2 OFFSET 2);

SELECT count(*) FROM (SELECT 1 FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') LIMIT 3 OFFSET 4);

SELECT count(*) FROM (SELECT 1 FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') LIMIT 3 OFFSET 4);

SELECT * FROM (SELECT host, ts, code FROM ft_sel_idx WHERE matches_term(lower(msg), 'error') LIMIT 100) ORDER BY host, ts;

SELECT * FROM (SELECT host, ts, code FROM ft_sel_plain WHERE matches_term(lower(msg), 'error') LIMIT 100) ORDER BY host, ts;

-- A limit keeps reading the proven rows from postings.
-- SQLNESS REPLACE (?s).*("term_files_proven":\d+,\s"term_rows_proven":\d+).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT ts, code FROM ft_sel_idx WHERE host = 'a' AND matches_term(lower(msg), 'error') LIMIT 10;

-- A table that deduplicates rows reads its files without the postings: an
-- overwritten or deleted row that matched a term must not come back.
CREATE TABLE ft_sel_upsert (
    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH (analyzer = 'English', case_sensitive = 'false', backend = 'inverted')
) ENGINE=mito WITH (append_mode = 'false');

INSERT INTO ft_sel_upsert VALUES ('a', 1000, 'error one'), ('a', 2000, 'error two'), ('b', 1000, 'ok');

ADMIN FLUSH_TABLE('ft_sel_upsert');

INSERT INTO ft_sel_upsert VALUES ('a', 1000, 'fine now'), ('a', 3000, 'error three'), ('b', 1000, 'error late');

ADMIN FLUSH_TABLE('ft_sel_upsert');

DELETE FROM ft_sel_upsert WHERE host = 'a' AND ts = 2000;

INSERT INTO ft_sel_upsert VALUES ('a', 3000, 'ok');

SELECT host, ts, msg FROM ft_sel_upsert WHERE matches_term(lower(msg), 'error') ORDER BY host, ts;

SELECT count(*) FROM ft_sel_upsert WHERE matches_term(lower(msg), 'error');

DROP TABLE ft_sel_idx;

DROP TABLE ft_sel_plain;

DROP TABLE ft_sel_upsert;
