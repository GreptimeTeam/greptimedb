CREATE TABLE phy (ts timestamp time index, val double) engine=metric with ("physical_metric_table" = "", "metric_table_partitions" = "1");

CREATE TABLE t1 (ts timestamp time index, val double, host string primary key) engine = metric with ("on_physical_table" = "phy");

INSERT INTO t1 VALUES ('host1',0, 0), ('host2', 1, 1,);

SELECT * from t1;

CREATE TABLE t2 (ts timestamp time index, job string primary key, val double) engine = metric with ("on_physical_table" = "phy");

SELECT * from t2;

INSERT INTO t2 VALUES ('job1', 0, 0), ('job2', 1, 1);

SELECT * from t2;

DROP TABLE t1;

DROP TABLE t2;

DESC TABLE phy;

SELECT ts, val, __tsid, host, job FROM phy;

DROP TABLE phy;

CREATE TABLE phy_default (ts timestamp time index, val double default 42) engine=metric with ("physical_metric_table" = "", "metric_table_partitions" = "1");

CREATE TABLE t_default (ts timestamp time index, val double default 42, host string primary key) engine = metric with ("on_physical_table" = "phy_default");

INSERT INTO t_default (host, ts) VALUES ('host1', 0), ('host2', 1);

SELECT host, ts, val FROM t_default ORDER BY host;

-- SQLNESS REPLACE (region\s\d+\(\d+\,\s\d+\)) region
INSERT INTO t_default (host, val) VALUES ('host3', 3);

DROP TABLE t_default;

DROP TABLE phy_default;

CREATE TABLE phy (
    ts timestamp time index,
    val double
) engine = metric with (
    "physical_metric_table" = "", "metric_table_partitions" = "1",
    "memtable.type" = "bulk",
    "primary_key_encoding" = "sparse"
);

CREATE TABLE t1 (ts timestamp time index, val double, host string primary key) engine = metric with ("on_physical_table" = "phy");

INSERT INTO t1 VALUES ('host1',0, 0), ('host2', 1, 1,);

SELECT * from t1;

CREATE TABLE t2 (ts timestamp time index, job string primary key, val double) engine = metric with ("on_physical_table" = "phy");

SELECT * from t2;

INSERT INTO t2 VALUES ('job1', 0, 0), ('job2', 1, 1);

SELECT * from t2;

ADMIN flush_table('phy');

-- SQLNESS ARG restart=true
INSERT INTO t2 VALUES ('job3', 0, 0), ('job4', 1, 1);

SELECT * from t1;

SELECT * from t2;

DROP TABLE t1;

DROP TABLE t2;

DESC TABLE phy;

DROP TABLE phy;
