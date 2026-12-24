CREATE TABLE failed_tasks (
    event_ts TIMESTAMP TIME INDEX,
    job STRING PRIMARY KEY,
    val DOUBLE
);

CREATE TABLE total_tasks (
    ts TIMESTAMP TIME INDEX,
    job STRING PRIMARY KEY,
    val DOUBLE
);

INSERT INTO failed_tasks VALUES
    (0, 'api', 2), (5000, 'api', 4),
    (0, 'batch', 6), (5000, 'batch', 8);

INSERT INTO total_tasks VALUES
    (0, 'api', 4), (5000, 'api', 16),
    (0, 'batch', 8), (5000, 'batch', 2);

-- The job label sorts between event_ts and ts. Pair job with job and time with time.
-- SQLNESS SORT_RESULT 2 1
TQL EVAL (0, 5, '5s') failed_tasks / total_tasks;

-- Reusing failed_tasks selects the binary-island planner. It must match the same rows.
-- SQLNESS SORT_RESULT 2 1
TQL EVAL (0, 5, '5s') failed_tasks / (failed_tasks + total_tasks);

DROP TABLE total_tasks;
DROP TABLE failed_tasks;
