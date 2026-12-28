SELECT j.nested.message AS message FROM json2_strings ORDER BY ts;

ADMIN FLUSH_TABLE('json2_strings');
ADMIN COMPACT_TABLE('json2_strings');

SELECT j.nested.message AS message FROM json2_strings ORDER BY ts;
