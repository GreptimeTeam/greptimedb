-- `count(DISTINCT <constant>)` is 1 over non-empty input and 0 over empty input.
-- `count(DISTINCT *)` counts distinct time index values.
CREATE TABLE count_distinct_literal (
  ts TIMESTAMP(3) TIME INDEX,
  k STRING PRIMARY KEY,
  v BIGINT,
)
PARTITION ON COLUMNS (k) (k < 'm', k >= 'm')
ENGINE=mito WITH (append_mode='true');

INSERT INTO count_distinct_literal VALUES
  (1, 'a', 10),
  (2, 'a', NULL),
  (3, 'z', 30),
  (4, 'z', 40),
  (4, 'b', 50),
  (4, 'y', 60);

ADMIN FLUSH_TABLE('count_distinct_literal');

SELECT count(DISTINCT 1) FROM count_distinct_literal WHERE true;

SELECT count(DISTINCT 2) FROM count_distinct_literal WHERE true;

SELECT count(DISTINCT 1) FROM count_distinct_literal;

SELECT count(DISTINCT ts) FROM count_distinct_literal WHERE true;

SELECT count(DISTINCT *) FROM count_distinct_literal WHERE true;

SELECT count(DISTINCT 1) FROM count_distinct_literal WHERE false;

SELECT count(DISTINCT *) FROM count_distinct_literal WHERE false;

-- A single time index value.
SELECT count(DISTINCT 1) FROM count_distinct_literal WHERE ts = 4;

SELECT count(DISTINCT *) FROM count_distinct_literal WHERE ts = 4;

-- Multiple time index values.
SELECT count(DISTINCT 1) FROM count_distinct_literal WHERE v >= 30;

SELECT count(DISTINCT *) FROM count_distinct_literal WHERE v >= 30;

SELECT count(DISTINCT 1), count(DISTINCT *) FROM count_distinct_literal;

SELECT count(DISTINCT 1) AS l, count(DISTINCT *) AS s FROM count_distinct_literal;

SELECT count(DISTINCT 1) FROM count_distinct_literal HAVING count(DISTINCT *) > 1;

SELECT DISTINCT count(DISTINCT 1) OVER (), count(DISTINCT *) OVER () FROM count_distinct_literal;

SELECT count(*), count(1), count(DISTINCT 2) FROM count_distinct_literal WHERE true;

SELECT k, count(DISTINCT 1) FROM count_distinct_literal GROUP BY k ORDER BY k;

SELECT k, count(DISTINCT *) FROM count_distinct_literal GROUP BY k ORDER BY k;

SELECT count(DISTINCT 1) FILTER (WHERE v >= 30) FROM count_distinct_literal WHERE true;

SELECT count(DISTINCT 1) FILTER (WHERE v >= 100) FROM count_distinct_literal WHERE true;

SELECT count(DISTINCT *) FILTER (WHERE v >= 30) FROM count_distinct_literal WHERE true;

SELECT DISTINCT count(DISTINCT 1) OVER () FROM count_distinct_literal WHERE true;

SELECT DISTINCT count(DISTINCT *) OVER () FROM count_distinct_literal WHERE true;

SELECT ts, k, count(DISTINCT 1) RANGE '4ms' FROM count_distinct_literal ALIGN '4ms' BY (k) ORDER BY k, ts;

SELECT ts, k, count(DISTINCT *) RANGE '4ms' FROM count_distinct_literal ALIGN '4ms' BY (k) ORDER BY k, ts;

-- A view stores its plan before analysis.
CREATE VIEW count_distinct_star_view AS SELECT k, count(DISTINCT *) AS c FROM count_distinct_literal GROUP BY k;

SELECT * FROM count_distinct_star_view ORDER BY k;

CREATE VIEW count_distinct_one_view AS SELECT count(DISTINCT 1) AS c FROM count_distinct_literal;

SELECT * FROM count_distinct_one_view;

CREATE VIEW count_distinct_mixed_view AS SELECT count(DISTINCT 1) AS l, count(DISTINCT *) AS s FROM count_distinct_literal;

SELECT * FROM count_distinct_mixed_view;

DROP VIEW count_distinct_mixed_view;

DROP VIEW count_distinct_star_view;

DROP VIEW count_distinct_one_view;

DROP TABLE count_distinct_literal;
