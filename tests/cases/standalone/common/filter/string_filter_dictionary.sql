CREATE TABLE string_filter_dictionary (
    host STRING,
    `level` STRING,
    svc STRING,
    code INT,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (host)
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO string_filter_dictionary VALUES
    ('h1', 'ERROR', 'api', 500, 1),
    ('h1', 'INFO', 'api', 200, 2),
    ('h2', 'WARN', 'db', 200, 3),
    ('h2', 'ERROR', 'db', 503, 4),
    ('h1', NULL, 'api', 200, 5);

ADMIN FLUSH_TABLE('string_filter_dictionary');

-- The rows below stay in the memtable.
INSERT INTO string_filter_dictionary VALUES
    ('h2', 'ERROR', 'api', 500, 6),
    ('h1', 'DEBUG', 'db', 200, 7),
    ('h2', NULL, 'db', 200, 8);

SELECT count(*) FROM string_filter_dictionary WHERE `level` = 'ERROR';

SELECT count(*) FROM string_filter_dictionary WHERE `level` IN ('ERROR', 'WARN');

SELECT count(*) FROM string_filter_dictionary WHERE `level` <> 'INFO';

SELECT count(*) FROM string_filter_dictionary WHERE `level` IS NULL;

-- Lists longer than three stay `IN` lists and reach the SST prefilter.
SELECT count(*) FROM string_filter_dictionary
WHERE `level` NOT IN ('DEBUG', 'INFO', 'WARN', 'TRACE');

SELECT count(*) FROM string_filter_dictionary WHERE `level` IN ('ERROR', 'WARN', 'INFO', NULL);

SELECT count(*) FROM string_filter_dictionary WHERE `level` NOT IN ('ERROR', 'WARN', 'INFO', NULL);

SELECT svc, count(*) AS n FROM string_filter_dictionary
WHERE `level` = 'ERROR' GROUP BY svc ORDER BY svc;

SELECT ts, code FROM string_filter_dictionary
WHERE `level` = 'ERROR' AND svc = 'api' ORDER BY ts;

-- Columns compared only with literals are read as dictionaries, from SSTs and memtables.
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM string_filter_dictionary WHERE `level` = 'ERROR';

-- A column the query outputs keeps its string type.
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT `level`, count(*) FROM string_filter_dictionary
WHERE `level` = 'ERROR' GROUP BY `level`;

-- A column read by a non-literal comparison keeps its string type.
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM string_filter_dictionary WHERE `level` LIKE 'ERR%';

SELECT count(*) FROM string_filter_dictionary WHERE `level` LIKE 'ERR%';

ADMIN FLUSH_TABLE('string_filter_dictionary');

SELECT count(*) FROM string_filter_dictionary WHERE `level` = 'ERROR';

SELECT count(*) FROM string_filter_dictionary
WHERE `level` NOT IN ('DEBUG', 'INFO', 'WARN', 'TRACE');

SELECT count(*) FROM string_filter_dictionary WHERE `level` IN ('ERROR', 'WARN', 'INFO', NULL);

SELECT count(*) FROM string_filter_dictionary WHERE `level` NOT IN ('ERROR', 'WARN', 'INFO', NULL);

SELECT svc, count(*) AS n FROM string_filter_dictionary
WHERE `level` = 'ERROR' GROUP BY svc ORDER BY svc;

DROP TABLE string_filter_dictionary;

-- A table that is not append-only merges memtable and SST rows.
CREATE TABLE string_filter_dictionary_merge (
    host STRING,
    `level` STRING,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (host)
) WITH ('sst_format' = 'flat');

INSERT INTO string_filter_dictionary_merge VALUES ('h1', 'ERROR', 1), ('h2', 'INFO', 2);

ADMIN FLUSH_TABLE('string_filter_dictionary_merge');

INSERT INTO string_filter_dictionary_merge VALUES ('h1', 'INFO', 1), ('h3', 'ERROR', 3);

SELECT count(*) FROM string_filter_dictionary_merge WHERE `level` = 'ERROR';

-- SQLNESS REPLACE (?m)^\|.*SeqScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM string_filter_dictionary_merge WHERE `level` = 'ERROR';

ADMIN FLUSH_TABLE('string_filter_dictionary_merge');

SELECT count(*) FROM string_filter_dictionary_merge WHERE `level` = 'ERROR';

-- SQLNESS REPLACE (?m)^\|.*SeqScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM string_filter_dictionary_merge WHERE `level` = 'ERROR';

-- Scans of the same tag range read `level` in both layouts, in either order.
SELECT count(*) FROM string_filter_dictionary_merge WHERE host = 'h3' AND `level` = 'ERROR';

SELECT `level` FROM string_filter_dictionary_merge WHERE host = 'h3' AND `level` = 'ERROR';

SELECT count(*) FROM string_filter_dictionary_merge WHERE host = 'h3' AND `level` = 'ERROR';

DROP TABLE string_filter_dictionary_merge;
