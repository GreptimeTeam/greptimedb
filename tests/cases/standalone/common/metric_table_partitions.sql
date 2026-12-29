CREATE TABLE metric_hash_phy (ts TIMESTAMP TIME INDEX, val DOUBLE)
ENGINE=metric WITH (physical_metric_table='true', metric_table_partitions = '1');

SELECT COUNT(*) FROM information_schema.partitions WHERE table_name = 'metric_hash_phy';

DROP TABLE metric_hash_phy;

CREATE TABLE metric_hash_phy (ts TIMESTAMP TIME INDEX, val DOUBLE)
ENGINE=metric WITH (physical_metric_table='true', metric_table_partitions='4');

SHOW CREATE TABLE metric_hash_phy;

SELECT partition_expression, partition_description FROM information_schema.partitions
WHERE table_name = 'metric_hash_phy' ORDER BY partition_ordinal_position;

CREATE TABLE metric_hash_cpu (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE)
ENGINE=metric WITH (on_physical_table='metric_hash_phy');

INSERT INTO metric_hash_cpu VALUES ('host1', 1000, 1), ('host2', 2000, 2);

SELECT host, val FROM metric_hash_cpu ORDER BY ts;

DROP TABLE metric_hash_cpu;

DROP TABLE metric_hash_phy;
