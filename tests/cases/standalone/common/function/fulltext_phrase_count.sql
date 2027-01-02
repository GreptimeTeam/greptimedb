-- Rows and counts of phrase `matches_term` filters on a native full-text
-- column with positions must equal those of the same table without an index.
-- The indexed table holds a file written before the index had positions, a
-- file with positions and a memtable.
CREATE TABLE ft_phrase_idx (
    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING FULLTEXT INDEX WITH (analyzer = 'English', case_sensitive = 'false', backend = 'inverted')
) ENGINE=mito WITH (append_mode = 'true');

CREATE TABLE ft_phrase_plain (
    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING
) ENGINE=mito WITH (append_mode = 'true');

INSERT INTO ft_phrase_idx VALUES ('a', 1, 'could not connect'), ('a', 2, 'could  not connect'), ('b', 3, 'not could');

ADMIN FLUSH_TABLE('ft_phrase_idx');

INSERT INTO ft_phrase_plain VALUES ('a', 1, 'could not connect'), ('a', 2, 'could  not connect'), ('b', 3, 'not could');

ADMIN FLUSH_TABLE('ft_phrase_plain');

ALTER TABLE ft_phrase_idx MODIFY COLUMN msg SET FULLTEXT INDEX WITH (analyzer = 'English', case_sensitive = 'false', backend = 'inverted', positions = 'true');

INSERT INTO ft_phrase_idx VALUES ('a', 4, 'Could Not open'), ('a', 5, 'could-not open'), ('b', 6, 'xcould not'), ('a', 7, 'could not could not'), ('b', 8, 'could, not'), ('a', 9, 'could_not'), ('b', 10, 'i could'), ('b', 11, 'not now'), ('a', 12, 'error 404 not found'), ('b', 13, 'not not found'), ('a', 14, NULL), ('b', 15, 'could-not-connect'), ('a', 16, 'could not.');

ADMIN FLUSH_TABLE('ft_phrase_idx');

INSERT INTO ft_phrase_idx VALUES ('a', 17, 'could not reach'), ('b', 18, 'not found could');

INSERT INTO ft_phrase_plain VALUES ('a', 4, 'Could Not open'), ('a', 5, 'could-not open'), ('b', 6, 'xcould not'), ('a', 7, 'could not could not'), ('b', 8, 'could, not'), ('a', 9, 'could_not'), ('b', 10, 'i could'), ('b', 11, 'not now'), ('a', 12, 'error 404 not found'), ('b', 13, 'not not found'), ('a', 14, NULL), ('b', 15, 'could-not-connect'), ('a', 16, 'could not.');

ADMIN FLUSH_TABLE('ft_phrase_plain');

INSERT INTO ft_phrase_plain VALUES ('a', 17, 'could not reach'), ('b', 18, 'not found could');

-- A phrase, against punctuation, case, repeats and adjacent rows.
SELECT host, ts FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could not') ORDER BY host, ts;

SELECT host, ts FROM ft_phrase_plain WHERE matches_term(lower(msg), 'could not') ORDER BY host, ts;

SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could not');

SELECT count(*) FROM ft_phrase_plain WHERE matches_term(lower(msg), 'could not');

-- Phrases with other separators.
SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could-not');

SELECT count(*) FROM ft_phrase_plain WHERE matches_term(lower(msg), 'could-not');

SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could_not');

SELECT count(*) FROM ft_phrase_plain WHERE matches_term(lower(msg), 'could_not');

SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could, not');

SELECT count(*) FROM ft_phrase_plain WHERE matches_term(lower(msg), 'could, not');

-- Phrases in the other order, of three words and of a repeated word.
SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'not could');

SELECT count(*) FROM ft_phrase_plain WHERE matches_term(lower(msg), 'not could');

SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), '404 not found');

SELECT count(*) FROM ft_phrase_plain WHERE matches_term(lower(msg), '404 not found');

SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'not not');

SELECT count(*) FROM ft_phrase_plain WHERE matches_term(lower(msg), 'not not');

-- Phrases in an OR, beside a negated phrase, and in a time range.
SELECT host, ts FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could not') OR matches_term(lower(msg), 'not found') ORDER BY host, ts;

SELECT host, ts FROM ft_phrase_plain WHERE matches_term(lower(msg), 'could not') OR matches_term(lower(msg), 'not found') ORDER BY host, ts;

SELECT host, ts FROM ft_phrase_idx WHERE matches_term(lower(msg), 'connect') AND NOT matches_term(lower(msg), 'could not') ORDER BY host, ts;

SELECT host, ts FROM ft_phrase_plain WHERE matches_term(lower(msg), 'connect') AND NOT matches_term(lower(msg), 'could not') ORDER BY host, ts;

SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could not') AND ts >= 5;

SELECT count(*) FROM ft_phrase_plain WHERE matches_term(lower(msg), 'could not') AND ts >= 5;

-- How postings decided the phrase: the file with positions is proven, and the
-- file written before them is scanned without reading its postings.
-- SQLNESS REPLACE (?s).*("term_count":\{[^}]*\}).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could not');

-- SQLNESS REPLACE (?s).*("term_files_proven":\d+,\s"term_rows_proven":\d+).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT host, ts FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could not') ORDER BY host, ts;

-- A count that splits off the file with positions and selects the rows of the
-- partly covered file shows the term count once.
-- SQLNESS REPLACE (?s).*("term_count":\{[^}]*\}).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could') AND ts >= 2;

-- Counts per host of a phrase.
SELECT host, count(*) AS c FROM ft_phrase_idx WHERE matches_term(lower(msg), 'could not') GROUP BY host ORDER BY host;

SELECT host, count(*) AS c FROM ft_phrase_plain WHERE matches_term(lower(msg), 'could not') GROUP BY host ORDER BY host;

DROP TABLE ft_phrase_idx;

DROP TABLE ft_phrase_plain;

-- Terms with CJK characters match as substrings. Two CJK characters and
-- phrases that start and end with two of them are decided by the postings.
CREATE TABLE ft_han_idx (
    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING FULLTEXT INDEX WITH (backend = 'inverted', positions = 'true')
) ENGINE=mito WITH (append_mode = 'true');

CREATE TABLE ft_han_plain (
    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING
) ENGINE=mito WITH (append_mode = 'true');

INSERT INTO ft_han_idx VALUES ('a', 1, '登录手机号18888888888的动态key'), ('a', 2, '手机，号码'), ('b', 3, '旧手机'), ('b', 4, '手'), ('a', 5, 'iPhone手机'), ('b', 6, '手机号码 手机'), ('a', 7, NULL), ('a', 8, 'サーバーエラー発生'), ('b', 9, 'エラ'), ('a', 10, '오류가 발생'), ('b', 11, 'ユーザーJoséがログイン');

ADMIN FLUSH_TABLE('ft_han_idx');

INSERT INTO ft_han_plain VALUES ('a', 1, '登录手机号18888888888的动态key'), ('a', 2, '手机，号码'), ('b', 3, '旧手机'), ('b', 4, '手'), ('a', 5, 'iPhone手机'), ('b', 6, '手机号码 手机'), ('a', 7, NULL), ('a', 8, 'サーバーエラー発生'), ('b', 9, 'エラ'), ('a', 10, '오류가 발생'), ('b', 11, 'ユーザーJoséがログイン');

SELECT count(*) FROM ft_han_idx WHERE matches_term(lower(msg), '手机');

SELECT count(*) FROM ft_han_plain WHERE matches_term(lower(msg), '手机');

SELECT host, ts FROM ft_han_idx WHERE matches_term(lower(msg), '手机号') ORDER BY host, ts;

SELECT host, ts FROM ft_han_plain WHERE matches_term(lower(msg), '手机号') ORDER BY host, ts;

SELECT count(*) FROM ft_han_idx WHERE matches_term(lower(msg), '手机，号码');

SELECT count(*) FROM ft_han_plain WHERE matches_term(lower(msg), '手机，号码');

SELECT count(*) FROM ft_han_idx WHERE matches_term(lower(msg), '手');

SELECT count(*) FROM ft_han_plain WHERE matches_term(lower(msg), '手');

-- SQLNESS REPLACE (?s).*("term_count":\{[^}]*\}).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM ft_han_idx WHERE matches_term(lower(msg), '手机号');

-- Kana and Hangul are split like Han characters.
SELECT host, ts FROM ft_han_idx WHERE matches_term(lower(msg), 'エラ') ORDER BY host, ts;

SELECT host, ts FROM ft_han_plain WHERE matches_term(lower(msg), 'エラ') ORDER BY host, ts;

SELECT count(*) FROM ft_han_idx WHERE matches_term(lower(msg), 'エラー');

SELECT count(*) FROM ft_han_plain WHERE matches_term(lower(msg), 'エラー');

SELECT count(*) FROM ft_han_idx WHERE matches_term(lower(msg), '오류');

SELECT count(*) FROM ft_han_plain WHERE matches_term(lower(msg), '오류');

SELECT count(*) FROM ft_han_idx WHERE matches_term(lower(msg), '류가 발생');

SELECT count(*) FROM ft_han_plain WHERE matches_term(lower(msg), '류가 발생');

SELECT host, ts FROM ft_han_idx WHERE matches_term(lower(msg), 'josé') ORDER BY host, ts;

SELECT host, ts FROM ft_han_plain WHERE matches_term(lower(msg), 'josé') ORDER BY host, ts;

-- SQLNESS REPLACE (?s).*("term_count":\{[^}]*\}).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM ft_han_idx WHERE matches_term(lower(msg), 'エラー');

DROP TABLE ft_han_idx;

DROP TABLE ft_han_plain;
