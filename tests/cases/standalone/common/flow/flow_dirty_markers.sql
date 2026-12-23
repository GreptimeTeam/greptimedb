CREATE TABLE dirty_marker_source (
    series STRING,
    event_ts TIMESTAMP DEFAULT '1970-01-01 00:03:17',
    unrelated_ts TIMESTAMP,
    amount BIGINT,
    payload STRING,
    PRIMARY KEY (series),
    TIME INDEX (event_ts)
);

CREATE FLOW dirty_marker_flow SINK TO dirty_marker_sink AS
SELECT
    series,
    date_bin(INTERVAL '1 minute', event_ts) AS window_start,
    COUNT(*) AS row_count,
    SUM(amount) AS amount_sum
FROM dirty_marker_source
GROUP BY series, window_start;

-- A second flow reads the same source without a time window and keeps its own sink,
-- so one source write must update both flows.
CREATE FLOW dirty_marker_series_flow SINK TO dirty_marker_series_sink EVAL INTERVAL '1m' AS
SELECT
    series,
    max(amount) AS max_amount,
    max(event_ts) AS last_ts
FROM dirty_marker_source
GROUP BY series;

INSERT INTO dirty_marker_source
    (series, event_ts, unrelated_ts, amount, payload)
VALUES
    ('alpha', '1969-12-31 23:59:59', '2024-01-01 00:00:00', 2,
     'unused payload large enough to remain outside the projection'),
    ('alpha', '1970-01-01 00:00:01', '2024-01-01 00:00:01', 3,
     'unused payload large enough to remain outside the projection'),
    ('beta', '1969-12-31 23:58:59', '2024-01-01 00:00:02', 5,
     'unused payload large enough to remain outside the projection'),
    ('alpha', '1970-01-01 00:01:01', '2024-01-01 00:00:03', 7,
     'unused payload large enough to remain outside the projection'),
    ('beta', '1970-01-01 00:00:00', '2024-01-01 00:00:04', 11,
     'unused payload large enough to remain outside the projection');

INSERT INTO dirty_marker_source (series, unrelated_ts, amount, payload)
VALUES ('gamma', '2024-01-01 00:00:05', 13,
        'omitted event time uses its constant default');

-- Markers are delivered by a detached task, so a flush only runs the windows that are
-- already dirty. Each round sleeps a second and touches both flows, three times over, so
-- a notification that lands late is still observed before the sink is read.
-- SQLNESS SLEEP 1s
-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_flow');

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_series_flow');

-- SQLNESS SLEEP 1s
-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_flow');

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_series_flow');

-- SQLNESS SLEEP 1s
-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_flow');

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_series_flow');

SELECT series, window_start, row_count, amount_sum
FROM dirty_marker_sink
ORDER BY window_start, series;

-- The window-less flow aggregated the same source rows into its own sink.
SELECT series, max_amount, last_ts
FROM dirty_marker_series_sink
ORDER BY series;

-- The persisted source rows, including the defaulted time index, are unchanged by aggregation.
SELECT series, event_ts, unrelated_ts, amount
FROM dirty_marker_source
ORDER BY event_ts, series;

INSERT INTO dirty_marker_source
    (series, event_ts, unrelated_ts, amount, payload)
VALUES
    ('alpha', '1969-12-31 23:59:30', '2024-01-02 00:00:00', 4,
     'late row for an already aggregated window'),
    ('alpha', '1970-01-01 00:00:01', '2024-01-02 00:00:01', 20,
     'upsert of the existing primary key and time index');

-- The second phase repeats the three flush rounds for the same reason: the late row and
-- the upsert must reach both flows before the sinks are read again.
-- SQLNESS SLEEP 1s
-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_flow');

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_series_flow');

-- SQLNESS SLEEP 1s
-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_flow');

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_series_flow');

-- SQLNESS SLEEP 1s
-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_flow');

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dirty_marker_series_flow');

SELECT series, window_start, row_count, amount_sum
FROM dirty_marker_sink
ORDER BY window_start, series;

-- The late row and the upsert reach the second flow too.
SELECT series, max_amount, last_ts
FROM dirty_marker_series_sink
ORDER BY series;

SELECT series, event_ts, unrelated_ts, amount
FROM dirty_marker_source
ORDER BY event_ts, series;

DROP FLOW dirty_marker_flow;
DROP FLOW dirty_marker_series_flow;
DROP TABLE dirty_marker_sink;
DROP TABLE dirty_marker_series_sink;
DROP TABLE dirty_marker_source;
