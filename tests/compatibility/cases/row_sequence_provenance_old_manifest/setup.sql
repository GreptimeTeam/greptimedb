CREATE TABLE rs_provenance_table (
    host STRING PRIMARY KEY,
    ts TIMESTAMP TIME INDEX,
    val BIGINT
) ENGINE=mito;

INSERT INTO rs_provenance_table VALUES
    ('a', 1000, 10),
    ('a', 2000, 20),
    ('b', 3000, 30);

ADMIN FLUSH_TABLE('rs_provenance_table');

INSERT INTO rs_provenance_table VALUES
    ('b', 4000, 40),
    ('c', 5000, 50),
    ('c', 6000, 60);

ADMIN FLUSH_TABLE('rs_provenance_table');

ADMIN COMPACT_TABLE('rs_provenance_table');
