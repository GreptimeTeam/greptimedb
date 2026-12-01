-- Append mode: the scan does not apply last-row dedup, so a duplicated row shows up in a
-- plain count instead of collapsing into one.
CREATE TABLE repart_owned_range (
  host STRING,
  ts TIMESTAMP TIME INDEX,
  val INT,
  PRIMARY KEY (host)
) PARTITION ON COLUMNS (host) (
  host < 'h1',
  host >= 'h1' AND host < 'h2',
  host >= 'h2'
) WITH (append_mode = 'true');

-- Rows straddle every partition boundary, including the exact bound values.
INSERT INTO repart_owned_range VALUES
  ('a', 1, 1),
  ('h1', 2, 2),
  ('h1n', 3, 3),
  ('h2', 4, 4),
  ('zz', 5, 5);

ADMIN FLUSH_TABLE('repart_owned_range');

-- Split the middle partition. Both children inherit the flushed SST.
ALTER TABLE repart_owned_range REPARTITION (
  host >= 'h1' AND host < 'h2'
) INTO (
  host >= 'h1' AND host < 'h1m',
  host >= 'h1m' AND host < 'h2'
);

-- Only the left child accumulates L0 files, so the periodic compaction below rewrites it
-- and leaves the right child on the object both inherited. That asymmetry is what makes
-- the merge place a materialised copy next to the shared object.
INSERT INTO repart_owned_range VALUES ('h1', 10, 10);
ADMIN FLUSH_TABLE('repart_owned_range');
INSERT INTO repart_owned_range VALUES ('h1', 11, 11);
ADMIN FLUSH_TABLE('repart_owned_range');
INSERT INTO repart_owned_range VALUES ('h1', 12, 12);
ADMIN FLUSH_TABLE('repart_owned_range');
INSERT INTO repart_owned_range VALUES ('h1', 13, 13);
ADMIN FLUSH_TABLE('repart_owned_range');

ADMIN COMPACT_TABLE('repart_owned_range');
ADMIN FLUSH_TABLE('repart_owned_range');

-- Merge the two children: the left owns a materialised copy of its rows, the right still
-- references the object both inherited. Without the per-reference range the left rows
-- would be read a second time through that object.
ALTER TABLE repart_owned_range MERGE PARTITION (
  host >= 'h1' AND host < 'h1m',
  host >= 'h1m' AND host < 'h2'
);

ADMIN FLUSH_TABLE('repart_owned_range');
