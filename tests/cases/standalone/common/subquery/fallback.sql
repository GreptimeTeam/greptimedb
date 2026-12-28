CREATE TABLE fallback_subquery (
    host STRING,
    n INT,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (host)
) PARTITION ON COLUMNS (host) (
    host < 'm',
    host >= 'm'
);

INSERT INTO fallback_subquery VALUES
    ('a', 1, 1000),
    ('b', 2, 2000),
    ('y', 3, 3000),
    ('z', 4, 4000);

-- The cast added by the union conflicts with the sort key, which the normal push down rejects.
-- SQLNESS PROTOCOL MYSQL
SELECT CAST(n AS BIGINT) AS n FROM fallback_subquery WHERE n = (SELECT max(n) FROM fallback_subquery)
UNION ALL (SELECT n FROM fallback_subquery ORDER BY n)
ORDER BY n;

-- SQLNESS PROTOCOL MYSQL
SET allow_query_fallback = true;

-- Fallback must also read the subquery table from its regions.
-- SQLNESS PROTOCOL MYSQL
SELECT CAST(n AS BIGINT) AS n FROM fallback_subquery WHERE n = (SELECT max(n) FROM fallback_subquery)
UNION ALL (SELECT n FROM fallback_subquery ORDER BY n)
ORDER BY n;

-- SQLNESS PROTOCOL MYSQL
SELECT CAST(n AS BIGINT) AS n FROM fallback_subquery WHERE host IN (SELECT host FROM fallback_subquery WHERE n > 2)
UNION ALL (SELECT n FROM fallback_subquery ORDER BY n)
ORDER BY n;

-- Restore the shared MySQL connection before another case uses it.
-- SQLNESS PROTOCOL MYSQL
SET allow_query_fallback = false;

DROP TABLE fallback_subquery;
