-- Full-text predicates must return the rows that evaluating them row by row
-- returns, whatever the index backend and wherever the rows live. Each table goes
-- through the same stages: one SST plus a memtable, two SSTs, and one compacted
-- SST. Each stage first projects every predicate without a filter, which
-- is the answer without an index, then filters by each predicate.
--
-- `granularity = '1'` and two-row row groups let the Bloom index prune row groups
-- on this small table. Row 4 starts with U+0130 and row 5 with U+212A (Kelvin
-- sign); `lower` maps them to `i` plus U+0307 and to `k`. `label` is NULL on even
-- rows, so `NOT (a AND b)` is TRUE where `a` is FALSE and `b` is NULL.

CREATE TABLE ft_sem_bloom_ci (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false', granularity = '1'),
    label STRING
) WITH ('max_row_group_row_count' = '2');

INSERT INTO ft_sem_bloom_ci VALUES
    (1, 'Error: disk full', 'a'),
    (2, 'terror alert', NULL),
    (3, '错误error日志', 'b'),
    (4, 'İerror at boot', NULL),
    (5, 'Kerror kelvin', 'c');

ADMIN flush_table('ft_sem_bloom_ci');

INSERT INTO ft_sem_bloom_ci VALUES
    (6, '中文日志', NULL),
    (7, 'connection refused by peer', 'd'),
    (8, NULL, NULL),
    (9, 'ERROR retry', 'e'),
    (10, 'disk ok', NULL);

-- One SST and a memtable.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_bloom_ci ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

ADMIN flush_table('ft_sem_bloom_ci');

-- Two SSTs.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_bloom_ci ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

ADMIN compact_table('ft_sem_bloom_ci');

-- One compacted SST.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_bloom_ci ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_bloom_ci WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

DROP TABLE ft_sem_bloom_ci;

CREATE TABLE ft_sem_bloom_cs (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'true', granularity = '1'),
    label STRING
) WITH ('max_row_group_row_count' = '2');

INSERT INTO ft_sem_bloom_cs VALUES
    (1, 'Error: disk full', 'a'),
    (2, 'terror alert', NULL),
    (3, '错误error日志', 'b'),
    (4, 'İerror at boot', NULL),
    (5, 'Kerror kelvin', 'c');

ADMIN flush_table('ft_sem_bloom_cs');

INSERT INTO ft_sem_bloom_cs VALUES
    (6, '中文日志', NULL),
    (7, 'connection refused by peer', 'd'),
    (8, NULL, NULL),
    (9, 'ERROR retry', 'e'),
    (10, 'disk ok', NULL);

-- One SST and a memtable.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_bloom_cs ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

ADMIN flush_table('ft_sem_bloom_cs');

-- Two SSTs.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_bloom_cs ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

ADMIN compact_table('ft_sem_bloom_cs');

-- One compacted SST.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_bloom_cs ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_bloom_cs WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

DROP TABLE ft_sem_bloom_cs;

CREATE TABLE ft_sem_tantivy (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'tantivy', case_sensitive = 'false', granularity = '1'),
    label STRING
) WITH ('max_row_group_row_count' = '2');

INSERT INTO ft_sem_tantivy VALUES
    (1, 'Error: disk full', 'a'),
    (2, 'terror alert', NULL),
    (3, '错误error日志', 'b'),
    (4, 'İerror at boot', NULL),
    (5, 'Kerror kelvin', 'c');

ADMIN flush_table('ft_sem_tantivy');

INSERT INTO ft_sem_tantivy VALUES
    (6, '中文日志', NULL),
    (7, 'connection refused by peer', 'd'),
    (8, NULL, NULL),
    (9, 'ERROR retry', 'e'),
    (10, 'disk ok', NULL);

-- One SST and a memtable.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_tantivy ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

ADMIN flush_table('ft_sem_tantivy');

-- Two SSTs.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_tantivy ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

ADMIN compact_table('ft_sem_tantivy');

-- One compacted SST.

SELECT ts, matches_term(msg, 'error') AS "cs_error", matches_term(lower(msg), 'error') AS "ci_error", matches_term(lower(msg), 'kerror') AS "ci_kerror", matches(msg, 'Error') AS "m_error", matches(msg, 'error -retry') AS "m_error_not_retry", matches(msg, '"Connection Refused"') AS "m_phrase", matches_term(msg, '中文') AS "han_pair", matches_term(msg, '中') AS "han_one", NOT (matches_term(lower(msg), 'disk') AND label = 'x') AS "not_and_null", matches_term(lower(msg), 'error') OR msg LIKE '%refused%' AS "or_like", matches_term(lower(msg), 'error') AND label IS NULL AS "and_label" FROM ft_sem_tantivy ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, 'error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'kerror') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, 'Error') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, 'error -retry') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches(msg, '"Connection Refused"') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, '中文') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(msg, '中') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE NOT (matches_term(lower(msg), 'disk') AND label = 'x') ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') OR msg LIKE '%refused%' ORDER BY ts;

SELECT ts FROM ft_sem_tantivy WHERE matches_term(lower(msg), 'error') AND label IS NULL ORDER BY ts;

DROP TABLE ft_sem_tantivy;
