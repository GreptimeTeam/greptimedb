-- The default is unchanged across restart, so this checks recovery, not route persistence.
-- Until automatic Narthex selection lands, only IF NOT EXISTS distinguishes the DDL paths.
CREATE TABLE auto_phy (greptime_timestamp TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, greptime_value DOUBLE)
ENGINE=metric WITH ('physical_metric_table'='true', 'sst_format'='narthex');
CREATE TABLE auto_metric (greptime_timestamp TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, greptime_value DOUBLE)
ENGINE=metric WITH ('on_physical_table'='auto_phy');

CREATE FLOW auto_route SINK TO auto_sink EVAL INTERVAL '1m' AS
TQL EVAL (now() - now(), now() - (now() - '5s'::interval), '5s') auto_metric;
-- Route inference must not reject an unused definition before the no-op check.
CREATE FLOW IF NOT EXISTS auto_route SINK TO auto_sink EVAL INTERVAL '1m' AS
TQL EVAL (now() - now(), now() - (now() + '15s'::interval), '5s') auto_metric;
INSERT INTO auto_metric (greptime_timestamp, host, greptime_value) VALUES (0, 'before', 1.0);
ADMIN FLUSH_TABLE('auto_phy');
ADMIN FLUSH_FLOW('auto_route');
SELECT DISTINCT host FROM auto_sink ORDER BY host;

-- SQLNESS ARG restart=true
INSERT INTO auto_metric (greptime_timestamp, host, greptime_value) VALUES (0, 'after', 2.0);
ADMIN FLUSH_TABLE('auto_phy');
ADMIN FLUSH_FLOW('auto_route');
SELECT DISTINCT host FROM auto_sink ORDER BY host;

DROP FLOW auto_route;
DROP TABLE auto_sink;
DROP TABLE auto_metric;
DROP TABLE auto_phy;
