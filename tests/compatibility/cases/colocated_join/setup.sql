-- The old binary owns both tables and their routes. The join key is the only
-- partition key on each side, the key columns have different names, the key
-- type is the same, and both sides use the same two half-open ranges.
CREATE TABLE colocated_left (
    l_key INT,
    l_value INT,
    l_ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (l_key)
)
PARTITION ON COLUMNS (l_key) (
    l_key < 10,
    l_key >= 10
);

-- On the three-datanode compat cluster a two-region table advances the metasrv
-- round-robin allocator by two nodes. A one-region table between the target
-- tables advances it by one more, so the second two-region table gets the same
-- leader as the first for each matching range.
CREATE TABLE colocated_peer_shift (
    g INT,
    g_ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (g)
);

CREATE TABLE colocated_right (
    r_key INT,
    r_label STRING,
    r_ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (r_key)
)
PARTITION ON COLUMNS (r_key) (
    r_key < 10,
    r_key >= 10
);

DROP TABLE colocated_peer_shift;

INSERT INTO colocated_left VALUES
    (1, 10, 1),
    (9, 90, 2),
    (10, 100, 3),
    (12, 120, 4);

INSERT INTO colocated_right VALUES
    (1, 'r1', 11),
    (2, 'r2', 12),
    (10, 'r10', 13),
    (11, 'r11', 14);

ADMIN FLUSH_TABLE('colocated_left');
ADMIN FLUSH_TABLE('colocated_right');
