-- Layout progress of the compaction time windows of a region.
-- The table reports which share of the visible sample SST bytes of a window
-- already sits at level 1, so it can stay below 1.0 while no compaction is
-- runnable.

DESC TABLE information_schema.compaction_progress;

-- An unknown region has no rows, and constant projections keep the row count.
SELECT count(*) FROM information_schema.compaction_progress WHERE region_id = 18446744073709551615;
SELECT 1 FROM information_schema.compaction_progress WHERE region_id = 18446744073709551615;

CREATE TABLE progress_demo (
    host STRING,
    ts TIMESTAMP TIME INDEX,
    val DOUBLE,
) ENGINE=mito
WITH (
    'compaction.type' = 'twcs',
    'compaction.twcs.time_window' = '1h'
);

INSERT INTO progress_demo VALUES ('a', 1000, 1.0);
ADMIN FLUSH_TABLE('progress_demo');
INSERT INTO progress_demo VALUES ('b', 2000, 2.0);
ADMIN FLUSH_TABLE('progress_demo');

-- SQLNESS SLEEP 2s
-- Both level-0 files of the window are pending until they are merged, even
-- though a single flush alone cannot reach the merge trigger.
SELECT window_seconds,
       l0_files,
       l1_files,
       l0_files + l1_files AS total_files,
       compaction_progress,
       is_compacting,
       expected_files,
       layout_readiness,
       excess_files
FROM information_schema.compaction_progress
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'progress_demo');

-- A predicate the datanode cannot encode in a Substrait request stays on the
-- frontend and does not fail the query.
SELECT DISTINCT region_role
FROM information_schema.compaction_progress
WHERE region_role SIMILAR TO 'Lead.r';

-- The region value is the same share over both levels.
-- SQLNESS SLEEP 2s
SELECT compaction_progress
FROM information_schema.region_statistics
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'progress_demo')
  AND region_role = 'Leader';

-- A strict-window merge rewrites the window into one level-1 file.
ADMIN COMPACT_TABLE(
    'progress_demo',
    'strict_window',
    'window=3600,start_time=1970-01-01T00:00:00Z,end_time=1970-01-01T01:00:00Z'
);

-- SQLNESS SLEEP 2s
SELECT window_seconds, l0_files, l1_files, compaction_progress,
       expected_files, layout_readiness, excess_files
FROM information_schema.compaction_progress
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'progress_demo');

-- SQLNESS SLEEP 2s
SELECT compaction_progress
FROM information_schema.region_statistics
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'progress_demo')
  AND region_role = 'Leader';

DROP TABLE progress_demo;

-- Inherit the Parquet split size from the database. A single oversized file
-- has no excess, even if its reference file count is greater than one.
CREATE DATABASE progress_db WITH (
    'compaction.type' = 'twcs',
    'compaction.twcs.max_output_file_size' = '1B'
);
CREATE TABLE progress_db.inherited (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=mito;
INSERT INTO progress_db.inherited VALUES (1000, 1.0);
ADMIN FLUSH_TABLE('progress_db.inherited');

SELECT expected_files = l0_bytes AS uses_db_limit, layout_readiness, excess_files
FROM information_schema.compaction_progress
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'progress_db' AND table_name = 'inherited')
  AND expected_files > 1;

DROP TABLE progress_db.inherited;
DROP DATABASE progress_db;

-- Narthex never splits by size. Count sample files only, not series indexes.
CREATE TABLE progress_physical (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val DOUBLE)
ENGINE=metric WITH (
    physical_metric_table = 'true', sst_format = 'Narthex',
    'compaction.type' = 'twcs', 'compaction.twcs.time_window' = '1h',
    'compaction.twcs.max_output_file_size' = '1B'
);
CREATE TABLE progress_metric (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val DOUBLE)
ENGINE=metric WITH (on_physical_table = 'progress_physical');
INSERT INTO progress_metric (ts, host, val) VALUES (1000, 'a', 1.0);
ADMIN FLUSH_TABLE('progress_physical');
INSERT INTO progress_metric (ts, host, val) VALUES (2000, 'b', 2.0);
ADMIN FLUSH_TABLE('progress_physical');

SELECT expected_files, layout_readiness, excess_files
FROM information_schema.compaction_progress
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'progress_physical')
  AND layout_readiness < 1 AND excess_files > 0;

DROP TABLE progress_metric;
DROP TABLE progress_physical;
