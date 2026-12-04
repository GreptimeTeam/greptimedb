CREATE TABLE partition_on_time_index (
  host STRING,
  ts TIMESTAMP TIME INDEX,
  cpu DOUBLE,
  PRIMARY KEY (host)
) PARTITION ON COLUMNS (ts) (
  ts < '2024-01-01 00:00:00'
);

CREATE TABLE partition_on_time_index_via_alter (
  host STRING,
  ts TIMESTAMP TIME INDEX,
  cpu DOUBLE,
  PRIMARY KEY (host)
);

ALTER TABLE partition_on_time_index_via_alter PARTITION ON COLUMNS (ts) (
  ts < '2024-01-01 00:00:00'
);

CREATE TABLE partition_on_non_time_index (
  host STRING,
  ts TIMESTAMP TIME INDEX,
  cpu DOUBLE,
  PRIMARY KEY (host)
) PARTITION ON COLUMNS (host) (
  host < 'b',
  host >= 'b'
);

DROP TABLE partition_on_non_time_index;

DROP TABLE partition_on_time_index_via_alter;
