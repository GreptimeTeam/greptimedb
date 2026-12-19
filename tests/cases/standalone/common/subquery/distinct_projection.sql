CREATE TABLE distinct_projection (
    pk1 STRING,
    pk2 STRING,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (pk1, pk2)
) PARTITION ON COLUMNS (ts) (
    ts < '2024-01-02 00:00:00',
    ts >= '2024-01-02 00:00:00'
);

-- The two copies of ('a', 'x') belong to different regions.
INSERT INTO distinct_projection VALUES
    ('a', 'x', '2024-01-01 01:00:00'),
    ('a', 'y', '2024-01-01 02:00:00'),
    ('a', 'x', '2024-01-02 01:00:00');

SELECT pk1 FROM (SELECT DISTINCT pk1, pk2 FROM distinct_projection) q;

SELECT pk1, pk2 FROM (SELECT DISTINCT pk1, pk2 FROM distinct_projection) q ORDER BY pk1, pk2;

-- Both keys map to the same output even though the projection still has two columns.
SELECT pk1, length(pk2) AS n FROM (SELECT DISTINCT pk1, pk2 FROM distinct_projection) q;

DROP TABLE distinct_projection;
