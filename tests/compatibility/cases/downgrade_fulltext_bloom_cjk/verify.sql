-- v1.3.3 would probe 出, エラー and 오류가, none of which the current bloom blob stores.
SELECT ts, msg FROM t_fulltext_bloom_cjk_downgrade WHERE msg LIKE '%が出る%' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk_downgrade WHERE matches_term(msg, 'エラー') ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk_downgrade WHERE matches_term(msg, '오류가') ORDER BY ts;
