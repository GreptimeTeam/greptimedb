-- The count was captured by the current writer before the downgrade.
SELECT path_index_blobs FROM paths_writer_check;

-- Released readers only need to scan the persisted rows; they do not use the new index.
SELECT ts, j.service.name AS name FROM paths_downgrade ORDER BY ts;
SELECT ts FROM paths_downgrade WHERE j.service.name = 'api' ORDER BY ts;
SELECT ts FROM paths_downgrade WHERE j.service.name IS NULL ORDER BY ts;
