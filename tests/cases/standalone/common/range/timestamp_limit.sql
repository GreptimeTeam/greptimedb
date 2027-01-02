CREATE TABLE host (
  ts timestamp(3) time index,
  val BIGINT,
);

INSERT INTO TABLE host VALUES (8000000000000001, 1);

-- The window that starts at `TO` would end after the largest timestamp, and the one two steps
-- before it would start before the smallest. The row is in the window between them.
SELECT ts::BIGINT AS window_start, n FROM (SELECT ts, count(val) RANGE '292277024y' AS n FROM host ALIGN '250000000y' TO (8000000000000000::TIMESTAMP_MS));

-- The only window that has the row would end after the largest timestamp.
SELECT ts::BIGINT AS window_start, n FROM (SELECT ts, count(val) RANGE '292277024y' AS n FROM host ALIGN '292277024y' TO (8000000000000000::TIMESTAMP_MS));

DROP TABLE host;
