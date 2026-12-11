CREATE TABLE cdw_metrics (
    ts TIMESTAMP(3) TIME INDEX,
    k STRING PRIMARY KEY,
    v BIGINT
);

INSERT INTO cdw_metrics VALUES
    (1, 'a', 10),
    (2, 'a', NULL),
    (3, 'z', 30),
    (4, 'z', 40),
    (4, 'b', 50),
    (4, 'y', 60);

CREATE VIEW cdw_star AS SELECT count(DISTINCT *) AS c FROM cdw_metrics;

CREATE VIEW cdw_star_by_k AS SELECT k, count(DISTINCT *) AS c FROM cdw_metrics GROUP BY k;

CREATE VIEW cdw_one AS SELECT count(DISTINCT 1) AS c FROM cdw_metrics;
