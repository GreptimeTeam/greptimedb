CREATE TABLE flow_diag_src (ts TIMESTAMP TIME INDEX, n INT);

CREATE FLOW flow_diag SINK TO flow_diag_sink EVAL INTERVAL '1h' AS
SELECT ts, n FROM flow_diag_src WHERE n > 0;

-- An unfiltered full query runs even with no input. Zero rows is not a skip.
ADMIN FLUSH_FLOW('flow_diag');

SELECT status, trigger_type, last_affected_rows,
       last_success_time IS NOT NULL AS succeeded,
       last_duration_ms IS NOT NULL AS timed,
       success_count > 0 AS counted, failure_count, last_error_code
FROM information_schema.flow_statistics WHERE flow_name = 'flow_diag';

INSERT INTO flow_diag_src VALUES ('2026-01-01 00:00:00', 1);

ADMIN FLUSH_FLOW('flow_diag');

SELECT status, last_affected_rows, success_count >= 2 AS counted,
       execution_count = success_count AS all_succeeded, fallback_count
FROM information_schema.flow_statistics WHERE flow_name = 'flow_diag';

DROP FLOW flow_diag;
DROP TABLE flow_diag_sink;
DROP TABLE flow_diag_src;
