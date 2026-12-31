CREATE TABLE phy (ts timestamp time index, val double) engine=metric with ("physical_metric_table" = "", "metric_table_partitions" = "1");

CREATE TABLE logical_tbl (ts timestamp time index, val double, host string primary key) engine=metric with ("on_physical_table" = "phy");

INSERT INTO logical_tbl (ts, val, host) VALUES (1, 1.0, 'a');

SHOW CREATE TABLE logical_tbl;

ALTER TABLE phy RENAME phy_new;

SHOW CREATE TABLE logical_tbl;

SHOW CREATE TABLE phy;

SELECT host, val FROM logical_tbl;

CREATE TABLE logical_copy LIKE logical_tbl;

SHOW CREATE TABLE logical_copy;

INSERT INTO logical_copy (ts, val, host) VALUES (2, 2.0, 'b');

SELECT host, val FROM logical_copy;

CREATE TABLE greptime_physical_table (ts timestamp time index, val double) engine=metric with ("physical_metric_table" = "", "metric_table_partitions" = "1");

ALTER TABLE greptime_physical_table RENAME default_phy_new;

CREATE TABLE nphy (
  ts TIMESTAMP TIME INDEX,
  host STRING PRIMARY KEY,
  cpu DOUBLE
) ENGINE=metric WITH (physical_metric_table='true', metric_table_partitions = '1', sst_format='narthex');

CREATE TABLE nlogical (
  ts TIMESTAMP TIME INDEX,
  host STRING PRIMARY KEY,
  cpu DOUBLE
) ENGINE=metric WITH (on_physical_table='nphy');

INSERT INTO nlogical (ts, host, cpu) VALUES (1000, 'a', 1.5);

ALTER TABLE nphy RENAME nphy_new;

CREATE TABLE nphy_metrics_native_histogram (
  ts TIMESTAMP TIME INDEX,
  host STRING PRIMARY KEY,
  cpu DOUBLE
) ENGINE=metric WITH (physical_metric_table='true', metric_table_partitions = '1', sst_format='narthex');

ALTER TABLE nphy_metrics_native_histogram RENAME nphy_hist_new;

-- Stamped exemplar companion table cannot be renamed, while a `CREATE TABLE ... LIKE` copy can.
CREATE TABLE phy_metrics_exemplar (
  __table_id INT UNSIGNED NOT NULL,
  __tsid BIGINT UNSIGNED NOT NULL,
  greptime_metric STRING,
  greptime_timestamp TIMESTAMP(9) TIME INDEX,
  greptime_value DOUBLE,
  greptime_exemplar_labels JSON2,
  PRIMARY KEY (__table_id, __tsid, greptime_metric)
) ENGINE=mito WITH ('append_mode'='true', 'primary_key_encoding'='sparse', 'table_data_model'='greptime_metrics_exemplar_v1');

ALTER TABLE phy_metrics_exemplar RENAME phy_exemplar_new;

CREATE TABLE exemplar_backup LIKE phy_metrics_exemplar;

ALTER TABLE exemplar_backup RENAME exemplar_backup_new;

-- Ordinary tables cannot be renamed into reserved metric table names.
CREATE TABLE ordinary_tbl (ts TIMESTAMP TIME INDEX, val DOUBLE);

ALTER TABLE ordinary_tbl RENAME greptime_physical_table;

ALTER TABLE ordinary_tbl RENAME other_metrics_exemplar;

ALTER TABLE ordinary_tbl RENAME other_metrics_native_histogram;

-- Unstamped colliding ordinary tables remain renameable for recovery.
CREATE TABLE colliding_metrics_exemplar (ts TIMESTAMP TIME INDEX, val DOUBLE);

ALTER TABLE colliding_metrics_exemplar RENAME colliding_exemplar_recovered;

CREATE TABLE colliding_metrics_native_histogram (ts TIMESTAMP TIME INDEX, val DOUBLE);

ALTER TABLE colliding_metrics_native_histogram RENAME colliding_hist_recovered;

-- SQLNESS ARG restart=true
SHOW CREATE TABLE logical_tbl;

SHOW CREATE TABLE nlogical;

SELECT host, val FROM logical_tbl;

SELECT host, cpu FROM nlogical;

DROP TABLE logical_tbl;

DROP TABLE logical_copy;

DROP TABLE phy;

DROP TABLE greptime_physical_table;

DROP TABLE nlogical;

DROP TABLE nphy;

DROP TABLE nphy_metrics_native_histogram;

DROP TABLE phy_metrics_exemplar;

DROP TABLE exemplar_backup_new;

DROP TABLE ordinary_tbl;

DROP TABLE colliding_exemplar_recovered;

DROP TABLE colliding_hist_recovered;
