CREATE TABLE legacy_dense_phy (
    ts TIMESTAMP TIME INDEX,
    val DOUBLE
) ENGINE = metric WITH ("physical_metric_table" = "");

CREATE TABLE legacy_dense_a (
    ts TIMESTAMP TIME INDEX,
    job STRING PRIMARY KEY,
    val DOUBLE
) ENGINE = metric WITH ("on_physical_table" = "legacy_dense_phy");

CREATE TABLE legacy_dense_b (
    ts TIMESTAMP TIME INDEX,
    job STRING PRIMARY KEY,
    val DOUBLE
) ENGINE = metric WITH ("on_physical_table" = "legacy_dense_phy");

INSERT INTO legacy_dense_a (job, ts, val) VALUES ('api', 1000, 1.5);
INSERT INTO legacy_dense_b (job, ts, val) VALUES ('api', 1000, 2.5);

ADMIN FLUSH_TABLE('legacy_dense_phy');
