-- SQLNESS REPLACE \|\s+[1-9][0-9]*\s+\| NODES
ADMIN CLEAR_CACHE('memory');

-- SQLNESS REPLACE \|\s+[1-9][0-9]*\s+\| NODES
ADMIN CLEAR_CACHE('write_cache_data');

-- SQLNESS REPLACE \|\s+[1-9][0-9]*\s+\| NODES
ADMIN CLEAR_CACHE('disk');

-- SQLNESS REPLACE \|\s+[1-9][0-9]*\s+\| NODES
ADMIN CLEAR_CACHE('all');

-- SQLNESS REPLACE \|\s+[1-9][0-9]*\s+\| NODES
ADMIN CLEAR_CACHE();

ADMIN CLEAR_CACHE('unknown_cache');
