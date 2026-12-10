CREATE TABLE sketch_create_hll (ts TIMESTAMP TIME INDEX, host STRING HLL INDEX);

CREATE TABLE sketch_create_kll (ts TIMESTAMP TIME INDEX, host STRING KLL INDEX);

CREATE TABLE sketch_create_mg (ts TIMESTAMP TIME INDEX, host STRING MG INDEX);

CREATE TABLE sketch_create_window (ts TIMESTAMP TIME INDEX) WITH ('index.sketch.time_window' = '10m');

DROP TABLE IF EXISTS sketch_create_hll;

DROP TABLE IF EXISTS sketch_create_kll;

DROP TABLE IF EXISTS sketch_create_mg;

DROP TABLE IF EXISTS sketch_create_window;
