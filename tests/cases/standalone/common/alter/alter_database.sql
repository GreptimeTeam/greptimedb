CREATE DATABASE alter_database;

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'ttl'='10s';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'ttl'='20s';

SHOW CREATE DATABASE alter_database;

-- SQLNESS ARG restart=true
SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'ttl'='';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'ttl'='😁';

ALTER DATABASE alter_database SET '🕶️'='1s';

ALTER DATABASE alter_database SET 'ttl'='40s';

ALTER DATABASE alter_database UNSET 'ttl';

ALTER DATABASE alter_database UNSET '🕶️';

SHOW CREATE DATABASE alter_database;

-- SQLNESS ARG restart=true
SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'compaction.type'='twcs';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'compaction.twcs.time_window'='2h';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'compaction.twcs.trigger_file_num'='8';

ALTER DATABASE alter_database SET 'compaction.twcs.active_window.trigger_file_num'='16';

ALTER DATABASE alter_database SET 'compaction.twcs.active_window.l1_merge_trigger'='12';

ALTER DATABASE alter_database SET 'compaction.twcs.inactive_window.trigger_file_num'='6';

ALTER DATABASE alter_database SET 'compaction.twcs.inactive_window.l1_merge_trigger'='10';

SHOW CREATE DATABASE alter_database;

-- SQLNESS ARG restart=true
SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'compaction.twcs.trigger_file_num'='8';

ALTER DATABASE alter_database SET 'compaction.twcs.max_output_file_size'='512MB';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'compaction.twcs.time_window'='1d';

SHOW CREATE DATABASE alter_database;

-- SQLNESS ARG restart=true
SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database UNSET 'compaction.twcs.trigger_file_num';

ALTER DATABASE alter_database UNSET 'compaction.twcs.active_window.l1_merge_trigger';

ALTER DATABASE alter_database UNSET 'compaction.twcs.inactive_window.trigger_file_num';

ALTER DATABASE alter_database UNSET 'compaction.twcs.inactive_window.l1_merge_trigger';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database UNSET 'compaction.twcs.time_window';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'compaction.twcs.fallback_to_local'='true';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database UNSET 'compaction.type';

ALTER DATABASE alter_database UNSET 'compaction.twcs.max_output_file_size';

ALTER DATABASE alter_database UNSET 'compaction.twcs.fallback_to_local';

SHOW CREATE DATABASE alter_database;

-- SQLNESS ARG restart=true
SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database SET 'invalid.compaction.option'='value';

ALTER DATABASE alter_database SET 'ttl'='1h';

ALTER DATABASE alter_database SET 'compaction.type'='twcs';

ALTER DATABASE alter_database SET 'compaction.twcs.time_window'='30m';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database UNSET 'ttl';

SHOW CREATE DATABASE alter_database;

-- Test sst_format option
ALTER DATABASE alter_database SET 'sst_format'='flat';

SHOW CREATE DATABASE alter_database;

USE alter_database;

CREATE TABLE monitor(ts TIMESTAMP TIME INDEX);

SHOW CREATE TABLE monitor;

USE public;

ALTER DATABASE alter_database SET 'sst_format'='primary_key';

SHOW CREATE DATABASE alter_database;

ALTER DATABASE alter_database UNSET 'sst_format';

SHOW CREATE DATABASE alter_database;

DROP DATABASE alter_database;

USE public;

ALTER DATABASE information_schema SET 'ttl'='1h';
