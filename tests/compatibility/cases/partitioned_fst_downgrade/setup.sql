CREATE TABLE t_partitioned_fst (
    ts TIMESTAMP TIME INDEX,
    label STRING INVERTED INDEX
);

INSERT INTO t_partitioned_fst VALUES (1, 'hit'), (2, 'miss'), (3, 'hit');

ADMIN FLUSH_TABLE('t_partitioned_fst');
