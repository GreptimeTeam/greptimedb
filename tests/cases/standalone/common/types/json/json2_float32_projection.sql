-- The first string rounds above 1.0 as FLOAT, but to 1.0 via DOUBLE.
CREATE TABLE json2_float32_projection (
    ts TIMESTAMP TIME INDEX,
    j JSON2
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO json2_float32_projection VALUES
    (1, '{"num":"1.0000000596046448"}'),
    (2, '{"num":"1.0"}');

SELECT ts FROM json2_float32_projection WHERE CAST(json_get(j, '$.num') AS FLOAT) = 1.0;

SELECT ts, j FROM json2_float32_projection WHERE CAST(json_get(j, '$.num') AS FLOAT) = 1.0;

SELECT ts FROM json2_float32_projection WHERE CAST(json_get(j, '$.num') AS FLOAT) > 1.0;

ADMIN FLUSH_TABLE('json2_float32_projection');

SELECT ts FROM json2_float32_projection WHERE CAST(json_get(j, '$.num') AS FLOAT) = 1.0;

SELECT ts, j FROM json2_float32_projection WHERE CAST(json_get(j, '$.num') AS FLOAT) = 1.0;

SELECT ts FROM json2_float32_projection WHERE CAST(json_get(j, '$.num') AS FLOAT) > 1.0;

DROP TABLE json2_float32_projection;
