SHOW CREATE TABLE repart_owned_range;

-- Every row survives the upgrade exactly once; append mode means nothing collapses a
-- duplicate, so the row count here is the visible row count.
SELECT * FROM repart_owned_range ORDER BY ts;

-- Rows of the merged partition are read through references that own a range.
SELECT * FROM repart_owned_range WHERE host >= 'h1' AND host < 'h2' ORDER BY ts;

-- A duplicated or dropped row shows up as a count other than the inserted one.
SELECT host, count(*) AS cnt FROM repart_owned_range GROUP BY host ORDER BY host;
