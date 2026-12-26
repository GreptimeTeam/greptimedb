-- Both regions contribute to the page. The row with v = 5 comes from the second one.
CREATE TABLE analyze_bounded_merge (
    p_id INT,
    v INT,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (p_id)
) PARTITION ON COLUMNS (p_id) (p_id < 100, p_id >= 100);

INSERT INTO analyze_bounded_merge VALUES
    (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4),
    (5, 6, 5), (6, 10, 6), (101, 5, 7), (102, 20, 8);

SELECT p_id, v FROM analyze_bounded_merge ORDER BY v LIMIT 4 OFFSET 2;

-- Prefetch may reach EOF for either region. Require two region details in
-- MergeScan and both Stage 1 rows, regardless of which plans are available.
-- SQLNESS REPLACE (?s)^.*?MergeScanExec:[^\n]*?"region_id":[^\n]*?"region_id":.*?\|\s*1\s*\|\s*0\s*\|.*?\|\s*1\s*\|\s*1\s*\|.*?(Total\srows:\s\d+).*$ two regions, two remote entries, $1
EXPLAIN ANALYZE VERBOSE SELECT p_id, v FROM analyze_bounded_merge ORDER BY v LIMIT 4 OFFSET 2;

-- Fetching twelve candidates exhausts both inputs. Both plans include a scan.
-- SQLNESS REPLACE (?s)^.*?MergeScanExec:[^\n]*?"region_id":[^\n]*?"region_id":.*?SeqScan:\sregion=.*?SeqScan:\sregion=.*?(Total\srows:\s\d+).*$ two regions, two remote scans, $1
EXPLAIN ANALYZE VERBOSE SELECT p_id, v FROM analyze_bounded_merge ORDER BY v LIMIT 10 OFFSET 2;

DROP TABLE analyze_bounded_merge;
