SELECT 'legacy_dense_a' AS metric_name, job, ts, val
FROM legacy_dense_a
UNION ALL
SELECT 'legacy_dense_b' AS metric_name, job, ts, val
FROM legacy_dense_b
ORDER BY metric_name, ts;

-- SQLNESS PROTOCOL MYSQL
SET query.experimental_native_promql = true;

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES query.experimental_native_promql;

-- SQLNESS PROTOCOL MYSQL
TQL EVAL (1, 1, '1s') sort({job="api"});
