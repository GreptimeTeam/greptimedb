CREATE TABLE t_fulltext_native_upgrade (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'tantivy', case_sensitive = 'false')
);

INSERT INTO t_fulltext_native_upgrade VALUES
    (1, 'disk full error'),
    (2, 'request ok'),
    (3, 'Error: timeout');

ADMIN FLUSH_TABLE('t_fulltext_native_upgrade');
