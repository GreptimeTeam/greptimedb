CREATE TABLE flow_time_range_left (
    host STRING,
    v DOUBLE,
    ts TIMESTAMP TIME INDEX
);

CREATE TABLE flow_time_range_right (
    host STRING,
    v DOUBLE,
    ts TIMESTAMP TIME INDEX
);

CREATE FLOW flow_time_range_join SINK TO flow_time_range_join_sink
EVAL INTERVAL '1h' AS
SELECT
    date_bin(INTERVAL '1 day', l.ts, '2024-01-01 00:00:00') AS day,
    count(*) AS matched_count,
    sum(l.v + r.v) AS total_value,
    round(stddev_pop(l.v + r.v), 6) AS value_stddev
FROM (
    SELECT
        host,
        ts,
        sum(v) AS v
    FROM
        flow_time_range_left
    WHERE
        ts >= '2024-01-01T00:00:00Z'
        AND ts < '2024-01-02T00:00:00Z'
    GROUP BY
        host,
        ts
) l
INNER JOIN (
    SELECT
        host,
        ts,
        sum(v) AS v
    FROM
        flow_time_range_right
    WHERE
        ts >= '2024-01-01T00:00:00Z'
        AND ts < '2024-01-02T00:00:00Z'
    GROUP BY
        host,
        ts
) r ON l.host = r.host AND l.ts = r.ts
GROUP BY
    day;

-- The timestamp at 2024-01-02T00:00:00Z is outside the half-open day bounds.
INSERT INTO flow_time_range_left VALUES
    ('host-a', 1.0, '2024-01-01T00:59:59Z'),
    ('host-a', 2.0, '2024-01-01T01:00:00Z'),
    ('host-a', 3.0, '2024-01-01T05:59:59Z'),
    ('host-a', 4.0, '2024-01-01T06:00:00Z'),
    ('host-a', 100.0, '2024-01-02T00:00:00Z');

INSERT INTO flow_time_range_right VALUES
    ('host-a', 10.0, '2024-01-01T00:59:59Z'),
    ('host-a', 10.0, '2024-01-01T01:00:00Z'),
    ('host-a', 10.0, '2024-01-01T05:59:59Z'),
    ('host-a', 10.0, '2024-01-01T06:00:00Z'),
    ('host-a', 100.0, '2024-01-02T00:00:00Z');

ADMIN FLUSH_TABLE('flow_time_range_left');

ADMIN FLUSH_TABLE('flow_time_range_right');

-- Same query shape outside flow context covers the distributed join optimizer.
SELECT
    date_bin(INTERVAL '1 day', l.ts, '2024-01-01 00:00:00') AS day,
    count(*) AS matched_count,
    sum(l.v + r.v) AS total_value,
    round(stddev_pop(l.v + r.v), 6) AS value_stddev
FROM (
    SELECT
        host,
        ts,
        sum(v) AS v
    FROM
        flow_time_range_left
    WHERE
        ts >= '2024-01-01T00:00:00Z'
        AND ts < '2024-01-02T00:00:00Z'
    GROUP BY
        host,
        ts
) l
INNER JOIN (
    SELECT
        host,
        ts,
        sum(v) AS v
    FROM
        flow_time_range_right
    WHERE
        ts >= '2024-01-01T00:00:00Z'
        AND ts < '2024-01-02T00:00:00Z'
    GROUP BY
        host,
        ts
) r ON l.host = r.host AND l.ts = r.ts
GROUP BY
    day
ORDER BY
    day;

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('flow_time_range_join');

SELECT
    day,
    matched_count,
    total_value,
    value_stddev
FROM
    flow_time_range_join_sink
ORDER BY
    day;

DROP FLOW flow_time_range_join;

DROP TABLE flow_time_range_join_sink;

DROP TABLE flow_time_range_left;

DROP TABLE flow_time_range_right;
