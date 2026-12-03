CREATE TABLE part_default (
  host STRING DEFAULT 'z',
  val DOUBLE,
  ts TIMESTAMP TIME INDEX,
  PRIMARY KEY (host)
)
PARTITION ON COLUMNS (host) (
  host < 'm',
  host >= 'm'
);

INSERT INTO part_default (val, ts) VALUES (1, 1);

INSERT INTO part_default (host, val, ts) VALUES ('z', 2, 2), ('a', 3, 3);

SELECT * FROM part_default ORDER BY ts;

SELECT * FROM part_default WHERE host = 'z' ORDER BY ts;

SELECT * FROM part_default WHERE host < 'm' ORDER BY ts;

DROP TABLE part_default;
