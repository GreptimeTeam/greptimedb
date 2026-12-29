# Reading Narthex metrics in ANALYZE VERBOSE

In the scanner output for each partition, look under
`metrics.narthex_metrics`. The `series_` prefix covers series indexes and
`samples_` covers sample data. The scanner omits zero values.

## How much data did the store supply?

| Metric | What it measures |
| --- | --- |
| `bytes.series_store`, `bytes.samples_store` | Bytes in buffers the object store returned to the range reader |
| `counts.series_store_ranges`, `counts.samples_store_ranges` | Number of nonempty buffers returned to the range reader |

These counters include foreground metadata reads and aligned pages. They
exclude background cache refills, retries and gaps between merged ranges.

For example, a sparse projection needs two 4 KiB ranges separated by a 4 KiB
gap. The store client can combine them into one 12 KiB GET. The range reader
receives two buffers, so the counters increase by 8 KiB and two ranges.
Use object store telemetry to measure transferred bytes and GET counts.

## Where did discovery wait?

In `elapsed`, `columnar_prepare_discovery_wall` is the sum of
`columnar_prepare_index_discovery_wall` for persisted indexes and
`columnar_prepare_mem_discovery_wall` for memtables. These durations measure
the time spent waiting for batches after read-ahead. The partition that
performs shared preparation records discovery once. Each caller records
`columnar_prepare_acquire_wall`, which can overlap with discovery and with
other callers' waits.
