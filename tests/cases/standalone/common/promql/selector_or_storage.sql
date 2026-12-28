-- Put the two matching hosts in different regions, with a third host that must not match.
CREATE TABLE or_regions (
    ts TIMESTAMP TIME INDEX,
    host STRING,
    "zone" STRING,
    v DOUBLE,
    PRIMARY KEY (host, "zone")
) PARTITION ON COLUMNS (host) (
    host < 'b',
    host >= 'b'
);

INSERT INTO or_regions VALUES
    (0, 'a', 'eu', 1),
    (0, 'b', NULL, 2),
    (0, 'c', 'us', 100);

ADMIN FLUSH_TABLE('or_regions');

TQL EVAL (0, 0, '1s') sum(or_regions{host="a" or host="b"});

-- An empty label matcher must also select host b, whose zone is NULL.
TQL EVAL (0, 0, '1s') sum(or_regions{host="a" or zone=""});

TQL EVAL (0, 0, '1s') absent(or_regions{host="x" or host="y"});

TQL EVAL (0, 0, '1s') or_regions{host="x" or host="y"}[1m];

TQL EVAL (0, 0, '1s') sum(sum_over_time(or_regions{host="a" or zone=""}[1m]));

DROP TABLE or_regions;
