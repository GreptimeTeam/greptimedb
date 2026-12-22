CREATE TABLE phy (ts timestamp time index, val double) engine=metric with ("physical_metric_table" = "");

CREATE TABLE logical_tbl (ts timestamp time index, val double, host string primary key) engine=metric with ("on_physical_table" = "phy");

INSERT INTO logical_tbl (ts, val, host) VALUES (1, 1.0, 'a');

SHOW CREATE TABLE logical_tbl;

ALTER TABLE phy RENAME phy_new;

SHOW CREATE TABLE logical_tbl;

SHOW CREATE TABLE phy_new;

SELECT host, val FROM logical_tbl;

CREATE TABLE logical_copy LIKE logical_tbl;

SHOW CREATE TABLE logical_copy;

INSERT INTO logical_copy (ts, val, host) VALUES (2, 2.0, 'b');

SELECT host, val FROM logical_copy;

-- Replay the displayed DDL against the same physical table under a fresh logical name.
CREATE TABLE IF NOT EXISTS "logical_replayed_flat" (
  "host" STRING NULL,
  "ts" TIMESTAMP(3) NOT NULL,
  "val" DOUBLE NULL,
  TIME INDEX ("ts"),
  PRIMARY KEY ("host")
)
ENGINE=metric
WITH(
  on_physical_table = 'phy_new',
  sst_format = 'flat'
);

SHOW CREATE TABLE logical_replayed_flat;

DROP TABLE logical_replayed_flat;

-- Reusing the old physical table name must not re-bind the existing logical table.
CREATE TABLE phy (ts timestamp time index, val double) engine=metric with ("physical_metric_table" = "");

CREATE TABLE other_logical (ts timestamp time index, val double, job string primary key) engine=metric with ("on_physical_table" = "phy");

INSERT INTO other_logical (ts, val, job) VALUES (3, 3.0, 'c');

SHOW CREATE TABLE logical_tbl;

SELECT host, val FROM logical_tbl;

SELECT job, val FROM other_logical;

CREATE TABLE nphy (
  ts TIMESTAMP TIME INDEX,
  host STRING PRIMARY KEY,
  cpu DOUBLE
) ENGINE=metric WITH (physical_metric_table='true', sst_format='narthex');

CREATE TABLE nlogical (
  ts TIMESTAMP TIME INDEX,
  host STRING PRIMARY KEY,
  cpu DOUBLE
) ENGINE=metric WITH (on_physical_table='nphy');

CREATE TABLE nlogical_stale_hint (
  ts TIMESTAMP TIME INDEX,
  host STRING PRIMARY KEY,
  cpu DOUBLE
) ENGINE=metric WITH (on_physical_table='nphy', sst_format='flat');

INSERT INTO nlogical (ts, host, cpu) VALUES (1000, 'a', 1.5);

SHOW CREATE TABLE nlogical;

ALTER TABLE nphy RENAME nphy_new;

SHOW CREATE TABLE nlogical;

SHOW CREATE TABLE nlogical_stale_hint;

SELECT host, cpu FROM nlogical;

-- Replay the displayed DDL against the same physical table under a fresh logical name.
CREATE TABLE IF NOT EXISTS "nlogical_replayed_narthex" (
  "cpu" DOUBLE NULL,
  "host" STRING NULL,
  "ts" TIMESTAMP(3) NOT NULL,
  TIME INDEX ("ts"),
  PRIMARY KEY ("host")
)
ENGINE=metric
WITH(
  on_physical_table = 'nphy_new',
  sst_format = 'narthex'
);

SHOW CREATE TABLE nlogical_replayed_narthex;

DROP TABLE nlogical_replayed_narthex;

-- SQLNESS ARG restart=true
SHOW CREATE TABLE logical_tbl;

SHOW CREATE TABLE nlogical;

SELECT host, val FROM logical_tbl;

SELECT host, cpu FROM nlogical;

DROP TABLE logical_tbl;

DROP TABLE logical_copy;

DROP TABLE other_logical;

DROP TABLE phy;

DROP TABLE phy_new;

DROP TABLE nlogical;

DROP TABLE nlogical_stale_hint;

DROP TABLE nphy_new;
