CREATE TABLE t_fulltext_tantivy_rebuild (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'tantivy', case_sensitive = 'false')
) WITH (append_mode = 'true');

INSERT INTO t_fulltext_tantivy_rebuild VALUES
    (1, 'disk full error'),
    (2, 'request ok'),
    (3, 'Error: timeout'),
    (4, NULL);

ADMIN FLUSH_TABLE('t_fulltext_tantivy_rebuild');
