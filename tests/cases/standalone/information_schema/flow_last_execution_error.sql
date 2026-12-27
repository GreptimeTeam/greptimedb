-- Verify that standalone flows record runtime execution errors in
-- information_schema.flows (`last_execution_error` and `last_execution_error_time`)
-- and clear them after a subsequent executed round succeeds.
CREATE TABLE flow_err_src (
    "number" INT,
    ts TIMESTAMP TIME INDEX
);

CREATE TABLE flow_err_sink (
    total BIGINT,
    time_window TIMESTAMP TIME INDEX
);

CREATE FLOW test_flow_last_exec_error
SINK TO flow_err_sink
EVAL INTERVAL '1h' AS
SELECT
    sum("number") AS total,
    date_bin(INTERVAL '1 second', ts) AS time_window
FROM
    flow_err_src
GROUP BY
    time_window;

-- Initially no execution error is recorded.
SELECT
    flow_name,
    last_execution_error,
    last_execution_error_time
FROM
    information_schema.flows
WHERE
    flow_name = 'test_flow_last_exec_error';

INSERT INTO flow_err_src VALUES (10, '2021-07-01 00:00:00.200');

-- Drop the sink table and flush the flow to trigger a runtime execution error.
DROP TABLE flow_err_sink;

ADMIN FLUSH_FLOW('test_flow_last_exec_error');

SELECT
    flow_name,
    last_execution_error,
    last_execution_error_time IS NOT NULL AS has_error_time
FROM
    information_schema.flows
WHERE
    flow_name = 'test_flow_last_exec_error';

-- Recreate the sink table with a mismatched schema (missing `total`) and flush again:
-- DataFusion plan errors must be surfaced with the column diff, not masked as Internal error.
CREATE TABLE flow_err_sink (
    time_window TIMESTAMP TIME INDEX
);

-- SQLNESS REPLACE (in\scontext:\sFailed\sto\srewrite\splan:[\s\S]*) in context: Failed to rewrite plan
ADMIN FLUSH_FLOW('test_flow_last_exec_error');

SELECT
    flow_name,
    last_execution_error NOT LIKE 'Internal error%' AS not_masked_internal,
    last_execution_error LIKE '%Flow output schema does not match sink table schema%' AS has_schema_mismatch,
    last_execution_error LIKE '%extra flow columns not in sink: [\"total\"]%' AS has_column_diff,
    last_execution_error_time IS NOT NULL AS has_error_time
FROM
    information_schema.flows
WHERE
    flow_name = 'test_flow_last_exec_error';

-- Recreate the sink table with the expected schema and flush again to verify recovery clears the error.
DROP TABLE flow_err_sink;

CREATE TABLE flow_err_sink (
    total BIGINT,
    time_window TIMESTAMP TIME INDEX
);

-- SQLNESS REPLACE (ADMIN\sFLUSH_FLOW\('\w+'\)\s+\|\n\+-+\+\n\|\s+)[0-9]+\s+\| $1 FLOW_FLUSHED  |
ADMIN FLUSH_FLOW('test_flow_last_exec_error');

SELECT
    flow_name,
    last_execution_error,
    last_execution_error_time
FROM
    information_schema.flows
WHERE
    flow_name = 'test_flow_last_exec_error';

SELECT total, time_window FROM flow_err_sink ORDER BY time_window;

DROP FLOW test_flow_last_exec_error;

DROP TABLE flow_err_src;

DROP TABLE flow_err_sink;
