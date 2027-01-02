CREATE TABLE percentile_cont_merge_batch (
    ts TIMESTAMP TIME INDEX,
    grp INT,
    shard INT,
    val DOUBLE,
    PRIMARY KEY (grp, shard)
)
PARTITION ON COLUMNS (shard) (shard < 1, shard >= 1)
ENGINE=mito;

INSERT INTO percentile_cont_merge_batch VALUES
    (1000, 1, 0, 2.0),
    (2000, 1, 1, 10.0);

-- The two partitions contribute to the same group; p25 must be 4.
SELECT grp, percentile_cont(val, 0.25) AS p25
FROM percentile_cont_merge_batch GROUP BY grp;

DROP TABLE percentile_cont_merge_batch;
