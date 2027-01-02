CREATE TABLE compat_sql_input (
  ts TIMESTAMP(3) TIME INDEX,
  series STRING,
  v DOUBLE,
  PRIMARY KEY(series)
);

CREATE FLOW compat_sql_eval_flow
SINK TO compat_sql_eval_sink
EVAL INTERVAL '1s'
AS
SELECT
  date_trunc('second', now()) AS ts,
  count(v) AS value_count
FROM compat_sql_input
GROUP BY date_trunc('second', now());

CREATE TABLE compat_tql_input (
  ts TIMESTAMP(3) TIME INDEX,
  host STRING,
  idc STRING,
  val DOUBLE,
  PRIMARY KEY(host, idc)
);

CREATE FLOW compat_tql_eval_flow
SINK TO compat_tql_eval_sink
EVAL INTERVAL '1s'
AS
TQL EVAL (now() - '1m'::interval, now(), '5s') count_values("status_code", compat_tql_input);

CREATE TABLE compat_tql_source_before_upgrade (
  ts TIMESTAMP(3) TIME INDEX,
  source_table_names STRING
);

INSERT INTO compat_tql_source_before_upgrade
SELECT CAST('1970-01-01 00:00:00' AS TIMESTAMP(3)), source_table_names
FROM information_schema.flows
WHERE flow_name = 'compat_tql_eval_flow';
