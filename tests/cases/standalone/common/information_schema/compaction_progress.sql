-- Layout progress of the compaction windows and series index buckets.
-- The table reports how many bytes of the installed SST layout already broke no
-- compaction rule, so it can stay below 1.0 while no compaction is runnable.

DESC TABLE information_schema.compaction_progress;

-- An unknown region has no rows, and constant projections keep the row count.
SELECT count(*) FROM information_schema.compaction_progress WHERE region_id = 18446744073709551615;
SELECT 1 FROM information_schema.compaction_progress WHERE region_id = 18446744073709551615;

CREATE TABLE progress_demo (
    host STRING,
    ts TIMESTAMP TIME INDEX,
    val DOUBLE,
);

INSERT INTO progress_demo VALUES ('a', 1000, 1.0);
ADMIN FLUSH_TABLE('progress_demo');
INSERT INTO progress_demo VALUES ('b', 2000, 2.0);
ADMIN FLUSH_TABLE('progress_demo');

-- SQLNESS SLEEP 2s
-- Level-0 files of the active window are pending until they are merged, even
-- though a single flush alone cannot reach the merge trigger.
SELECT kind,
       window_seconds > 0 AS has_window,
       window_state,
       total_files >= 2 AS at_least_two,
       l0_files >= 2 AS has_l0,
       pending_files = l0_files AS all_l0_pending,
       pending_reason,
       converged
FROM information_schema.compaction_progress
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'progress_demo')
  AND kind = 'sample';

-- The published summary follows the layout event, so a heartbeat sample sees
-- the same pending window as the detail above once it has propagated.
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
SELECT kind, window_state, l0_files, pending_files, pending_reason, converged, compaction_progress
FROM information_schema.compaction_progress
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'progress_demo')
  AND kind = 'sample';

-- SQLNESS SLEEP 2s
SELECT compaction_progress
FROM information_schema.region_statistics
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'progress_demo')
  AND region_role = 'Leader';

DROP TABLE progress_demo;
