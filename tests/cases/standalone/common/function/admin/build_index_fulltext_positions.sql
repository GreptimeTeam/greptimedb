CREATE TABLE ft_positions_bloom (
    ts TIMESTAMP TIME INDEX,
    msg TEXT FULLTEXT INDEX WITH (backend = 'bloom', positions = 'true'),
);

CREATE TABLE ft_positions (
    ts TIMESTAMP TIME INDEX,
    msg TEXT FULLTEXT INDEX WITH (backend = 'inverted'),
);

INSERT INTO ft_positions VALUES
(1, 'could not connect'),
(2, 'could  not connect'),
(3, 'not could');

ADMIN FLUSH_TABLE('ft_positions');

ALTER TABLE ft_positions MODIFY COLUMN msg SET FULLTEXT INDEX WITH (backend = 'bloom', positions = 'true');

ALTER TABLE ft_positions MODIFY COLUMN msg SET FULLTEXT INDEX WITH (backend = 'inverted', positions = 'true');

SHOW CREATE TABLE ft_positions;

INSERT INTO ft_positions VALUES
(4, 'Could Not open'),
(5, 'could-not open'),
(6, 'xcould not');

ADMIN FLUSH_TABLE('ft_positions');

-- The first file was written without positions, the second with them.
SELECT min_ts, index_version FROM information_schema.ssts_manifest
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 'ft_positions')
ORDER BY min_ts;

SELECT ts FROM ft_positions WHERE matches_term(lower(msg), 'could not') ORDER BY ts;

-- Only the file without positions is rebuilt.
ADMIN BUILD_INDEX('ft_positions');

SELECT min_ts, index_version FROM information_schema.ssts_manifest
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 'ft_positions')
ORDER BY min_ts;

SELECT ts FROM ft_positions WHERE matches_term(lower(msg), 'could not') ORDER BY ts;

-- SQLNESS ARG restart=true
-- The rebuilt file keeps its positions after a restart, so nothing is rebuilt again.
ADMIN BUILD_INDEX('ft_positions');

SELECT min_ts, index_version FROM information_schema.ssts_manifest
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 'ft_positions')
ORDER BY min_ts;

-- Files with positions also serve a column without them.
ALTER TABLE ft_positions MODIFY COLUMN msg SET FULLTEXT INDEX WITH (backend = 'inverted');

SHOW CREATE TABLE ft_positions;

ADMIN BUILD_INDEX('ft_positions');

SELECT min_ts, index_version FROM information_schema.ssts_manifest
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 'ft_positions')
ORDER BY min_ts;

-- Switching to Bloom rebuilds every file.
ALTER TABLE ft_positions MODIFY COLUMN msg SET FULLTEXT INDEX WITH (backend = 'bloom');

ADMIN BUILD_INDEX('ft_positions');

SELECT min_ts, index_version FROM information_schema.ssts_manifest
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 'ft_positions')
ORDER BY min_ts;

SELECT ts FROM ft_positions WHERE matches_term(lower(msg), 'could not') ORDER BY ts;

DROP TABLE ft_positions;
