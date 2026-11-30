CREATE TABLE case_time_input (
    "EventTime" TIMESTAMP TIME INDEX,
    "eventtime" TIMESTAMP,
    v BIGINT
);

CREATE FLOW case_time_flow SINK TO case_time_sink AS
SELECT date_bin(INTERVAL '1 minute', "EventTime", '2024-01-01') AS bucket, sum(v) AS total
FROM case_time_input
GROUP BY bucket;

-- Filtering on the lowercase column would drop the second row and the entire second bucket.
INSERT INTO case_time_input VALUES
    ('2024-01-01 10:00:05', '2024-01-01 10:00:09', 10),
    ('2024-01-01 10:00:15', '2024-01-01 10:07:15', 20),
    ('2024-01-01 10:01:05', '2024-01-01 10:08:05', 40);

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('case_time_flow');

SELECT date_bin(INTERVAL '1 minute', "EventTime", '2024-01-01') AS bucket, sum(v) AS total
FROM case_time_input
GROUP BY bucket
ORDER BY bucket;

SELECT bucket, total FROM case_time_sink ORDER BY bucket;

DROP FLOW case_time_flow;
DROP TABLE case_time_input;
DROP TABLE case_time_sink;

CREATE TABLE dotted_time_input ("event.time" TIMESTAMP TIME INDEX, v BIGINT);

CREATE FLOW dotted_time_flow SINK TO dotted_time_sink AS
SELECT date_bin(INTERVAL '1 minute', "event.time", '2024-01-01') AS bucket, sum(v) AS total
FROM dotted_time_input
GROUP BY bucket;

INSERT INTO dotted_time_input VALUES ('2024-01-01 10:00:05', 10);

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('dotted_time_flow');

SELECT bucket, total FROM dotted_time_sink ORDER BY bucket;

DROP FLOW dotted_time_flow;
DROP TABLE dotted_time_input;
DROP TABLE dotted_time_sink;
