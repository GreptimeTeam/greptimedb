--- test information_schema.session_variables ----

USE INFORMATION_SCHEMA;

-- The table reports the session's own state, using the column names TiDB
-- documents for `information_schema.session_variables`. TiDB declares
-- `variable_name varchar(64) NOT NULL` and `variable_value varchar(1024)`
-- nullable; GreptimeDB strings carry no length bound and this table always
-- produces a value, so both columns are unbounded `string` and NOT NULL. The
-- names match TiDB, the widths and the nullability of `variable_value` do not.
DESC TABLE SESSION_VARIABLES;

-- Defaults before anything is set on the session.
SELECT VARIABLE_NAME, VARIABLE_VALUE
FROM SESSION_VARIABLES
ORDER BY VARIABLE_NAME;

-- `SET` on the same connection is reflected in the table, and agrees with the
-- `@@` lookup that already worked. MySQL is the channel that supports
-- `max_execution_time`, and it keeps one session across statements.
-- SQLNESS PROTOCOL MYSQL
SET SESSION max_execution_time = 2000;

-- SQLNESS PROTOCOL MYSQL
SELECT @@session.max_execution_time;

-- SQLNESS PROTOCOL MYSQL
SELECT VARIABLE_VALUE
FROM INFORMATION_SCHEMA.SESSION_VARIABLES
WHERE VARIABLE_NAME = 'max_execution_time';

-- SQLNESS PROTOCOL MYSQL
SET SESSION time_zone = 'Asia/Shanghai';

-- SQLNESS PROTOCOL MYSQL
SELECT VARIABLE_VALUE
FROM INFORMATION_SCHEMA.SESSION_VARIABLES
WHERE VARIABLE_NAME = 'time_zone';

-- SQLNESS PROTOCOL MYSQL
SET SESSION skip_wal = 'true';

-- SQLNESS PROTOCOL MYSQL
SELECT VARIABLE_VALUE
FROM INFORMATION_SCHEMA.SESSION_VARIABLES
WHERE VARIABLE_NAME = 'skip_wal';

-- MySQL compatibility values come from the same definitions the protocol
-- answers `@@` from, so the table and the protocol agree. Before this shared
-- definition existed, `@@sql_mode` reported `0` while `SHOW VARIABLES` reported
-- the real mode; both now report the real mode.
-- SQLNESS PROTOCOL MYSQL
SELECT @@sql_mode;

-- SQLNESS PROTOCOL MYSQL
SELECT VARIABLE_VALUE
FROM INFORMATION_SCHEMA.SESSION_VARIABLES
WHERE VARIABLE_NAME = 'sql_mode';

-- `SHOW VARIABLES LIKE 'name'` must agree with the table too, not just `@@`.
-- Before the shared definitions reached this path it answered with a blank row.
-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES LIKE 'wait_timeout';

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES LIKE 'sql_mode';

-- The lookup is case-insensitive, as MySQL's is.
-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES LIKE 'WAIT_TIMEOUT';

-- A name the shared definitions do not cover keeps the blank compatibility row.
-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES LIKE 'not_a_variable';

-- SQLNESS PROTOCOL MYSQL
SELECT @@wait_timeout;

-- SQLNESS PROTOCOL MYSQL
SELECT VARIABLE_VALUE
FROM INFORMATION_SCHEMA.SESSION_VARIABLES
WHERE VARIABLE_NAME = 'wait_timeout';

-- `query.*` options report the engine's effective value, so an option the
-- session never set shows its default instead of going missing.
SELECT VARIABLE_NAME, VARIABLE_VALUE
FROM SESSION_VARIABLES
WHERE VARIABLE_NAME = 'query.parallelism';

-- A variable the table does not report yields no row rather than an error.
SELECT VARIABLE_NAME, VARIABLE_VALUE
FROM SESSION_VARIABLES
WHERE VARIABLE_NAME = 'not_a_variable';

-- The table is listed among the information_schema tables.
SELECT table_schema, table_name
FROM TABLES
WHERE table_schema = 'information_schema' AND table_name = 'session_variables';

-- Both columns are registered in `information_schema.columns`.
SELECT column_name, data_type, is_nullable
FROM COLUMNS
WHERE table_schema = 'information_schema' AND table_name = 'session_variables'
ORDER BY column_name;

-- A prepared statement must not freeze the `query.*` values it reports. The
-- plan is built once at PREPARE time, but the table describes the session, so a
-- SET before EXECUTE has to be visible. MySQL keeps one session across these
-- statements, so the value set here is the one the EXECUTE must report.
-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 3;

-- SQLNESS PROTOCOL MYSQL
PREPARE session_variables_stmt FROM 'SELECT VARIABLE_VALUE FROM INFORMATION_SCHEMA.SESSION_VARIABLES WHERE VARIABLE_NAME = ''query.parallelism''';

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 8;

-- SQLNESS PROTOCOL MYSQL
EXECUTE session_variables_stmt;

-- The `SHOW` path re-evaluates the statement, so it already reported the live
-- value; the table must agree with it.
-- SQLNESS PROTOCOL MYSQL
SHOW query.parallelism;

-- SQLNESS PROTOCOL MYSQL
DEALLOCATE session_variables_stmt;

-- Restore the SQLness defaults on the shared session. Each case runs on a
-- connection that outlives it, so a leftover timeout, time zone, `skip_wal` or
-- `query.parallelism` would follow every later case on that connection.
-- SQLNESS PROTOCOL MYSQL
SET max_execution_time = 0;

-- SQLNESS PROTOCOL MYSQL
SET time_zone = 'UTC';

-- SQLNESS PROTOCOL MYSQL
SET skip_wal = 'false';

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 4;

-- SQLNESS PROTOCOL MYSQL
SHOW query.parallelism;

use public;
