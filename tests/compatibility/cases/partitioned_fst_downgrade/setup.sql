CREATE TABLE t_partitioned_fst (
    ts TIMESTAMP TIME INDEX,
    label STRING INVERTED INDEX
);

-- A dictionary of 32K distinct hashes exceeds the 512 KiB block target.
INSERT INTO t_partitioned_fst
SELECT number, md5(CAST(number AS STRING)) FROM public.numbers LIMIT 32768;

ADMIN FLUSH_TABLE('t_partitioned_fst');
