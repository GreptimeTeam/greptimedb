CREATE TABLE narthex_physical (
    ts TIMESTAMP TIME INDEX,
    host STRING PRIMARY KEY,
    cpu DOUBLE
) ENGINE=metric WITH (physical_metric_table='true', sst_format='Narthex');

CREATE TABLE narthex_cpu (
    ts TIMESTAMP TIME INDEX,
    host STRING PRIMARY KEY,
    cpu DOUBLE
) ENGINE=metric WITH (on_physical_table='narthex_physical');

INSERT INTO narthex_cpu (ts, host, cpu) VALUES (1000, 'a', 1.5), (2000, 'b', 2.5);

SELECT host, cpu FROM narthex_cpu ORDER BY host;

SELECT host, __tsid FROM narthex_physical ORDER BY host;

ADMIN FLUSH_TABLE('narthex_physical');

SELECT file_format, num_parts, file_path LIKE '%/' AS directory,
       SUM(num_rows) AS samples, MIN(min_ts) AS first_ts, MAX(max_ts) AS last_ts
FROM information_schema.ssts_manifest
WHERE file_format = 'narthex'
GROUP BY file_format, num_parts, file_path LIKE '%/';

SELECT index_type, num_parts, index_file_path LIKE '%/index/%/' AS directory,
       SUM(num_series) AS series, MIN(min_ts) AS first_ts, MAX(max_ts) AS last_ts,
       COUNT(blob_size) AS blobs
FROM information_schema.ssts_index_meta
WHERE index_type = 'narthex_series'
GROUP BY index_type, num_parts, index_file_path LIKE '%/index/%/';

INSERT INTO narthex_cpu (ts, host, cpu) VALUES (3000, 'a', 3.0);

SELECT host, SUM(cpu) FROM narthex_cpu GROUP BY host ORDER BY host;

SELECT ts, host, cpu FROM narthex_cpu ORDER BY ts;

SELECT ts, host, cpu FROM narthex_cpu ORDER BY ts DESC;

DROP TABLE narthex_cpu;

DROP TABLE narthex_physical;
