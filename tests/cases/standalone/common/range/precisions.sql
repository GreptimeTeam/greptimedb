CREATE TABLE host_sec (
  ts timestamp(0) time index,
  host STRING PRIMARY KEY,
  val DOUBLE,
);

INSERT INTO TABLE host_sec VALUES
    (0,  'host1', 0),
    (5,  'host1', null),
    (10, 'host1', 1),
    (15, 'host1', null),
    (20, 'host1', 2),
    (0,  'host2', 3),
    (5,  'host2', null),
    (10, 'host2', 4),
    (15, 'host2', null),
    (20, 'host2', 5);

-- Test on Timestamps of different precisions

SELECT ts, host, min(val) RANGE '5s' FROM host_sec ALIGN '5s' ORDER BY host, ts;

DROP TABLE host_sec;

CREATE TABLE host_us (
  ts timestamp(6) time index,
  host STRING PRIMARY KEY,
  val DOUBLE,
);

INSERT INTO TABLE host_us VALUES
    (-1000001, 'host1', 1),
    (-1,       'host1', 2),
    (0,        'host1', 3);

-- Rows before 1970 with a sub-millisecond part belong to the slot before them
SELECT ts, host, min(val) RANGE '1s' FROM host_us ALIGN '1s' ORDER BY host, ts;

DROP TABLE host_us;

CREATE TABLE host_ns (
  ts timestamp(9) time index,
  host STRING PRIMARY KEY,
  val DOUBLE,
);

INSERT INTO TABLE host_ns VALUES
    (-1000000001, 'host1', 1),
    (-1,          'host1', 2),
    (0,           'host1', 3);

SELECT ts, host, min(val) RANGE '1s' FROM host_ns ALIGN '1s' ORDER BY host, ts;

DROP TABLE host_ns;
