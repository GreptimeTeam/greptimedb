-- Exact percentile_cont sharing over a multi-region Mito table with NULLs and a repeated percentile.
CREATE TABLE share_exact_percentiles (
  ts TIMESTAMP TIME INDEX,
  grp INT,
  shard INT,
  val DOUBLE,
  PRIMARY KEY (grp, shard)
)
PARTITION ON COLUMNS (shard) (
  shard < 1,
  shard >= 1 AND shard < 2,
  shard >= 2
)
ENGINE = mito;

INSERT INTO share_exact_percentiles VALUES
  (1000, 1, 0, 2.0),
  (2000, 1, 1, 4.0),
  (3000, 1, 2, 6.0),
  (4000, 1, 0, 8.0),
  (5000, 1, 1, 10.0),
  (6000, 1, 2, 12.0),
  (7000, 1, 0, NULL),
  (8000, 2, 0, NULL),
  (9000, 2, 1, 1.0),
  (10000, 2, 2, 3.0),
  (11000, 2, 0, 5.0),
  (12000, 2, 1, 7.0),
  (13000, 3, 0, NULL),
  (14000, 3, 1, NULL),
  (15000, 3, 2, NULL);

SELECT
  grp,
  percentile_cont(val, 0.75) AS p75,
  percentile_cont(val, 0.25) AS p25,
  percentile_cont(val, 0.75) AS p75_repeat,
  percentile_cont(val, 0.50) AS p50
FROM share_exact_percentiles
GROUP BY grp
ORDER BY grp;

-- Same percentile in opposite directions, mixed with the direct form.
SELECT
  grp,
  percentile_cont(0.25) WITHIN GROUP (ORDER BY val DESC) AS p25_desc,
  percentile_cont(0.25) WITHIN GROUP (ORDER BY val ASC) AS p25_asc,
  percentile_cont(val, 0.75) AS p75_direct,
  percentile_cont(0.75) WITHIN GROUP (ORDER BY val DESC) AS p75_desc
FROM share_exact_percentiles
GROUP BY grp
ORDER BY grp;

-- One ordered percentile keeps the existing non-shared path.
SELECT grp, percentile_cont(0.25) WITHIN GROUP (ORDER BY val DESC) AS p25_desc
FROM share_exact_percentiles
GROUP BY grp
ORDER BY grp;

DROP TABLE share_exact_percentiles;
