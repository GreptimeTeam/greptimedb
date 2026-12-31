CREATE TABLE t_fulltext_bloom_cjk (
    ts TIMESTAMP TIME INDEX,
    msg STRING FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false', granularity = '1')
);

INSERT INTO t_fulltext_bloom_cjk VALUES
    (1, 'サーバーエラー発生'),
    (2, 'エラーが発生しました'),
    (3, '오류가 발생했습니다'),
    (4, 'ユーザーJoséがログイン'),
    (5, 'error 日志');

ADMIN FLUSH_TABLE('t_fulltext_bloom_cjk');
