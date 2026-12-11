CREATE TABLE sketch_alter (ts TIMESTAMP TIME INDEX, host STRING, PRIMARY KEY (host));

ALTER TABLE sketch_alter MODIFY COLUMN host SET HLL INDEX WITH (precision=12);

ALTER TABLE sketch_alter MODIFY COLUMN host SET KLL INDEX WITH (capacity=128);

ALTER TABLE sketch_alter MODIFY COLUMN host SET MG INDEX WITH (capacity=32);

ALTER TABLE sketch_alter MODIFY COLUMN host UNSET HLL INDEX;

ALTER TABLE sketch_alter MODIFY COLUMN host UNSET KLL INDEX;

ALTER TABLE sketch_alter MODIFY COLUMN host UNSET MG INDEX;

ALTER TABLE sketch_alter SET 'index.sketch.time_window' = '10m';

ALTER TABLE sketch_alter UNSET 'index.sketch.time_window';

SHOW CREATE TABLE sketch_alter;

DROP TABLE sketch_alter;
