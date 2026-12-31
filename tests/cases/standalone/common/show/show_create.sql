CREATE TABLE system_metrics (
  `id` INT UNSIGNED,
  host STRING,
  cpu DOUBLE,
  disk FLOAT COMMENT 'comment',
  ts TIMESTAMP NOT NULL DEFAULT current_timestamp(),
  TIME INDEX (ts),
  PRIMARY KEY (`id`, host)
)
PARTITION ON COLUMNS (`id`) (
  `id` < 5,
  `id` >= 5 AND `id` < 9,
  `id` >= 9
)
ENGINE=mito
WITH(
  ttl = '7d',
  write_buffer_size = '1KiB'
);

SHOW CREATE TABLE system_metrics;

SHOW CREATE TABLE system_metrics FOR POSTGRES_FOREIGN_TABLE;

DROP TABLE system_metrics;

create table table_without_partition (
  ts TIMESTAMP TIME INDEX NOT NULL DEFAULT current_timestamp()
);

show create table table_without_partition;

drop table table_without_partition;

CREATE TABLE hint_table (
  host STRING,
  ts TIMESTAMP TIME INDEX,
  cpu DOUBLE,
  PRIMARY KEY(host)
)
WITH ('repartition.column.hint' = 'host');

SHOW CREATE TABLE hint_table;

DROP TABLE hint_table;

CREATE TABLE multi_hint_table (
  host STRING,
  "zone" STRING,
  ts TIMESTAMP TIME INDEX,
  PRIMARY KEY(host, "zone")
)
WITH ('repartition.column.hint' = ' host, zone ');

SHOW CREATE TABLE multi_hint_table;

ALTER TABLE multi_hint_table SET 'repartition.column.hint' = 'host,,zone';

SHOW CREATE TABLE multi_hint_table;

DROP TABLE multi_hint_table;

CREATE TABLE alter_hint_table (
  host STRING,
  ts TIMESTAMP TIME INDEX,
  cpu DOUBLE,
  PRIMARY KEY(host)
);

ALTER TABLE alter_hint_table SET 'repartition.column.hint' = 'host';

SHOW CREATE TABLE alter_hint_table;

ALTER TABLE alter_hint_table UNSET 'repartition.column.hint';

SHOW CREATE TABLE alter_hint_table;

DROP TABLE alter_hint_table;

CREATE TABLE partition_num_hint_table (
  host STRING PRIMARY KEY,
  ts TIMESTAMP TIME INDEX
)
PARTITION ON COLUMNS (host) (
  host < 'm',
  host >= 'm'
)
WITH ('repartition.partition.num.hint' = ' 8 ');

SHOW CREATE TABLE partition_num_hint_table;

ALTER TABLE partition_num_hint_table SET 'repartition.partition.num.hint' = 16;

SHOW CREATE TABLE partition_num_hint_table;

ALTER TABLE partition_num_hint_table SET 'repartition.partition.num.hint' = '0';

ALTER TABLE partition_num_hint_table UNSET 'repartition.partition.num.hint';

ALTER TABLE partition_num_hint_table UNSET 'repartition.partition.num.hint';

SHOW CREATE TABLE partition_num_hint_table;

DROP TABLE partition_num_hint_table;

CREATE TABLE partition_num_hint_table (
  host STRING PRIMARY KEY,
  ts TIMESTAMP TIME INDEX
)
WITH ('repartition.partition.num.hint' = '10');

SHOW CREATE TABLE partition_num_hint_table;

DROP TABLE partition_num_hint_table;

CREATE TABLE partition_num_hint_table (
  host STRING PRIMARY KEY,
  ts TIMESTAMP TIME INDEX
)
WITH ('repartition.partition.num.hint' = 10);

SHOW CREATE TABLE partition_num_hint_table;

DROP TABLE partition_num_hint_table;

CREATE TABLE combined_hint_table (
  host STRING PRIMARY KEY,
  `service` STRING,
  ts TIMESTAMP TIME INDEX
);

ALTER TABLE combined_hint_table SET
  'repartition.column.hint' = 'host',
  'repartition.partition.num.hint' = 10;

SHOW CREATE TABLE combined_hint_table;

ALTER TABLE combined_hint_table SET
  'repartition.column.hint' = 'service',
  'repartition.partition.num.hint' = 0;

SHOW CREATE TABLE combined_hint_table;

ALTER TABLE combined_hint_table SET
  'repartition.partition.num.hint' = 20,
  'repartition.column.hint' = 'missing';

SHOW CREATE TABLE combined_hint_table;

ALTER TABLE combined_hint_table SET
  'repartition.partition.num.hint' = 20,
  'repartition.column.hint' = 'service';

SHOW CREATE TABLE combined_hint_table;

ALTER TABLE combined_hint_table SET
  'repartition.partition.num.hint' = 30,
  'repartition.partition.num.hint' = 40;

ALTER TABLE combined_hint_table SET
  'repartition.partition.num.hint' = 30,
  'ttl' = '7d';

ALTER TABLE combined_hint_table UNSET
  'repartition.column.hint',
  'repartition.partition.num.hint';

SHOW CREATE TABLE combined_hint_table;

DROP TABLE combined_hint_table;

CREATE TABLE not_supported_table_storage_option (
  `id` INT UNSIGNED,
  host STRING,
  cpu DOUBLE,
  disk FLOAT,
  ts TIMESTAMP NOT NULL DEFAULT current_timestamp(),
  TIME INDEX (ts),
  PRIMARY KEY (`id`, host)
)
PARTITION ON COLUMNS (`id`) (
  `id` < 5,
  `id` >= 5 AND `id` < 9,
  `id` >= 9
)
ENGINE=mito
WITH(
  storage = 'S3'
);

CREATE TABLE phy (ts timestamp time index, val double) engine=metric with ("physical_metric_table" = "", "metric_table_partitions" = "1");

CREATE TABLE t1 (ts timestamp time index, val double, host string primary key) engine = metric with ("on_physical_table" = "phy");

show create table phy;

show create table t1;

SHOW CREATE TABLE t1 FOR POSTGRES_FOREIGN_TABLE;

drop table t1;

drop table phy;

CREATE TABLE IF NOT EXISTS "phy" (
  "ts" TIMESTAMP(3) NOT NULL,
  "val" DOUBLE NULL,
  "__table_id" INT UNSIGNED NOT NULL,
  "__tsid" BIGINT UNSIGNED NOT NULL,
  "host" STRING NULL,
  "job" STRING NULL,
  TIME INDEX ("ts"),
  PRIMARY KEY ("__table_id", "__tsid", "host", "job")
)
ENGINE=mito
WITH(
   physical_metric_table = '',
);

show create table phy;

drop table phy;

CREATE TABLE IF NOT EXISTS "phy" (
  "ts" TIMESTAMP(3) NOT NULL,
  "val" DOUBLE NULL,
  "host" STRING NULL SKIPPING INDEX WITH(granularity = '8192', type = 'BLOOM'),
  TIME INDEX ("ts"),
  PRIMARY KEY ("host"),
)
ENGINE=metric
WITH(
  'index.granularity' = '8192',
  'index.type' = 'skipping',
  physical_metric_table = '', metric_table_partitions = '1'
);

show create table phy;

CREATE TABLE t1 (
    ts TIMESTAMP TIME INDEX, 
    val DOUBLE, 
    job STRING PRIMARY KEY
) ENGINE=metric WITH (
    "on_physical_table" = "phy"
);

show index from phy;

drop table t1;

drop table phy;

show create table numbers;

show create table information_schema.columns;

CREATE TABLE "specify_invereted_index_cols" (
  "ts" TIMESTAMP(3) NOT NULL,
  "val" DOUBLE NULL,
  "host" STRING NULL,
  "job" STRING NULL INVERTED INDEX,
  TIME INDEX ("ts"),
  PRIMARY KEY ("host", "job"),
);

show create table specify_invereted_index_cols;

drop table specify_invereted_index_cols;

CREATE TABLE "specify_empty_invereted_index_cols" (
  "ts" TIMESTAMP(3) NOT NULL,
  "val" DOUBLE NULL,
  "host" STRING NULL,
  "job" STRING NULL,
  TIME INDEX ("ts"),
  PRIMARY KEY ("host", "job"),
);

show create table specify_empty_invereted_index_cols;

drop table specify_empty_invereted_index_cols;

CREATE TABLE test_column_constrain_composite_indexes (
  `id` INT SKIPPING INDEX INVERTED INDEX,
  host STRING PRIMARY KEY SKIPPING INDEX FULLTEXT INDEX INVERTED INDEX,
  ts TIMESTAMP TIME INDEX,
);

show create table test_column_constrain_composite_indexes;

drop table test_column_constrain_composite_indexes;


CREATE TABLE `table_comment_in_cjk` (
    `ts` TIMESTAMP(3) NOT NULL COMMENT '时间戳',
    `val` DOUBLE NULL COMMENT '值',
    TIME INDEX ("ts"),
) WITH (comment = '你好\nこんにちは\n안녕하세요');

show create table table_comment_in_cjk;

drop table table_comment_in_cjk;
