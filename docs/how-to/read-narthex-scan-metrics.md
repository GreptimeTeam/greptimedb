# Reading a Narthex scan in EXPLAIN ANALYZE

If you only have a plan, search **all stages** for `narthex_`. In a distributed
query, the remote scan can report these metrics while the frontend's
`MergeScanExec` reports none. In `FORMAT JSON`, look in the scan node's
`metrics` object. Each scan already sums its partitions.

For example, given a Narthex metric named `narthex_requests` with a `host` tag:

```sql
EXPLAIN ANALYZE SELECT * FROM narthex_requests WHERE host='h03';
EXPLAIN ANALYZE FORMAT JSON SELECT * FROM narthex_requests WHERE host='h03';
TQL ANALYZE (1704067200,1704067785,'15s') narthex_requests{host="h03"};
```

## Where did the scan stop?

These are example totals from three TQL scans of the same persisted data.
The column names omit the `narthex_` prefix. A dash means the metric was absent.

| `host` | `series_blocks_considered` | `series_blocks_read` | `series_rows_examined` | `series_rows_output` | `samples_decoded_rows` | `samples_output_rows` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `absent` | 2 | 0 | 0 | 0 | — | — |
| `h03x` | 2 | 2 | 64 | 0 | — | — |
| `h03` | 2 | 2 | 64 | 2 | 40 | 40 |

- `absent`: the index visited leaves containing two blocks but started no block
  reads. Earlier file and page skips are not counted. Early termination can also
  leave blocks unread, so subtraction does not give a predicate rejection count.
- `h03x`: the index examined rows but returned none. No sample work was reported.
- `h03`: two index rows matched. They need not represent two distinct series.
  The disk sample reader returned 40 rows, not necessarily the final query count.

For columnar samples, `narthex_samples_decoded_rows` counts all rows in visited
blocks **before** time clipping or tail selection. A `LastRow` scan can count a
whole block while reconstructing only two values. Do not subtract
`narthex_samples_output_rows` to estimate how many decoded values were discarded.

`narthex_prepare_discovered_rows` counts rows delivered to preparation before
residual filtering. It includes in-memory discovery. A memtable-only scan can
report discovery without any disk counters. **Missing is not zero**: a measured
zero belongs to a group that ran; a missing group gives no measurement.

## Did the reader load bytes or spend time decoding?

In one SQL scan of `h03`, `narthex_series_payload_fetched_bytes` was 1,040 and
`narthex_samples_range_fetched_bytes` was 5,965. With warm caches both were zero,
yet the reader still returned 40 sample rows. These are bytes loaded at the
reader's cache boundary, not traffic to object storage. Sample ranges can include
keys, directories and read-ahead.

- `narthex_samples_range_fetch_elapsed` includes cache lookups, so it can be
  nonzero even when no bytes were loaded. It excludes opening parts and reading
  columnar metadata pages.
- `narthex_samples_batch_decode_elapsed` measures batch decoding, not IPC key
  reconstruction or downstream adaptation.
- `narthex_discovery_elapsed` measures how long the preparing partition waited
  for index and in-memory discovery batches. It excludes read-ahead work that
  finished before the wait began and time other partitions spent waiting for
  preparation.

These times do not add up to query latency. Concurrent readers
can accumulate more time than the query took. If discovery dominates and you
can rerun the query, use `EXPLAIN ANALYZE VERBOSE` and inspect `narthex_metrics`
for series metadata, payload fetch, decode, filtering and materialization.
A cached projection can skip fetch and decode but still require materialization.
