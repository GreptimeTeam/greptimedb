CREATE TABLE range_pruning (
    host STRING PRIMARY KEY,
    rack STRING,
    ts TIMESTAMP TIME INDEX
) PARTITION ON COLUMNS (host) (
    host < 'm',
    host >= 'm'
);

INSERT INTO range_pruning VALUES ('a', 'zzz', 0);

-- The outer host refers to rack. Pruning on the original host would skip the only row.
SELECT host FROM (SELECT rack AS host FROM range_pruning LIMIT 1) q WHERE host = 'zzz';

DROP TABLE range_pruning;
