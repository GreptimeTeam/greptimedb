CREATE TABLE json2_strings (
    ts TIMESTAMP TIME INDEX,
    j JSON2(nested.message STRING)
) WITH ('append_mode' = 'true', 'memtable.type' = 'bulk');

INSERT INTO json2_strings VALUES (1, '{"nested":{"message":"external string from SST"}}');
ADMIN FLUSH_TABLE('json2_strings');

-- Leave this batch unflushed for recovery by the new binary.
INSERT INTO json2_strings VALUES (2, '{"nested":{"message":"external string from WAL"}}');
