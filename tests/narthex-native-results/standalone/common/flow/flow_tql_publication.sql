CREATE TABLE flow_left (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING NOT NULL PRIMARY KEY);
CREATE TABLE flow_right (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING NOT NULL PRIMARY KEY);
INSERT INTO flow_left VALUES (0::Timestamp, 1, 'a');
INSERT INTO flow_right VALUES (0::Timestamp, 1, 'b');

-- Dropping the grouping key would overwrite one of the two series at each timestamp.
CREATE FLOW unsafe_groups SINK TO grouped_sink EVAL INTERVAL '1m' AS
TQL EVAL (now() - now(), now() - (now() - '5s'::interval), '5s') sum by (__name__) (flow_left or flow_right);

-- Two selectors of the same metric still have a single name after the union.
CREATE FLOW same_metric SINK TO same_metric_sink EVAL INTERVAL '1m' AS
TQL EVAL (now() - now(), now() - (now() - '5s'::interval), '5s') sum by (__name__) (flow_left{host="a"} or flow_left{host="b"});
ADMIN FLUSH_FLOW('same_metric');
SELECT * FROM same_metric_sink ORDER BY ts;
DROP FLOW same_metric;
DROP TABLE same_metric_sink;

-- A non-nullable tag and a calendar function both fit the nullable sink columns.
CREATE FLOW calendar_flow SINK TO calendar_sink EVAL INTERVAL '1m' AS
TQL EVAL (now() - now(), now() - (now() - '5s'::interval), '5s') hour(flow_left);
ADMIN FLUSH_FLOW('calendar_flow');
SELECT * FROM calendar_sink ORDER BY ts;
DROP FLOW calendar_flow;
DROP TABLE calendar_sink;

CREATE FLOW count_cte_flow SINK TO count_cte_sink EVAL INTERVAL '1m' AS
WITH q AS (TQL EVAL (now() - now(), now() - (now() - '5s'::interval), '5s') count(flow_left))
SELECT * FROM q;
ADMIN FLUSH_FLOW('count_cte_flow');
SELECT * FROM count_cte_sink ORDER BY ts;
DROP FLOW count_cte_flow;
DROP TABLE count_cte_sink;
DROP TABLE flow_left;
DROP TABLE flow_right;
