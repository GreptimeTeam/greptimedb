CREATE TABLE t_fulltext_bloom_cjk_downgrade (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false', granularity = '1')
);

INSERT INTO t_fulltext_bloom_cjk_downgrade VALUES
    (1, 'エラーが出る'),
    (2, 'エラー 発生'),
    (3, '오류가'),
    (4, 'ok');

ADMIN FLUSH_TABLE('t_fulltext_bloom_cjk_downgrade');
