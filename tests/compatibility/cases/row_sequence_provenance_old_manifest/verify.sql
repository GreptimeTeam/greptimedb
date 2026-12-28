SELECT ts, host, val FROM rs_provenance_table ORDER BY ts;

SELECT count(*) AS total FROM rs_provenance_table;

INSERT INTO rs_provenance_table VALUES ('d', 7000, 70), ('d', 8000, 80);

ADMIN FLUSH_TABLE('rs_provenance_table');

ADMIN COMPACT_TABLE('rs_provenance_table');

-- SQLNESS ARG restart=true
SELECT ts, host, val FROM rs_provenance_table ORDER BY ts;

INSERT INTO rs_provenance_table VALUES ('e', 9000, 90);

SELECT ts, host, val FROM rs_provenance_table ORDER BY ts;
