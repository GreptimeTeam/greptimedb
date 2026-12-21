# Table watermark compatibility

`legacy_record_batch_metrics.json` is a generated legacy-shaped JSON fixture, not a capture
from a released binary: the `RecordBatchMetrics` that a datanode sends in a Flight metrics
message, in the layout of GreptimeDB commit `65230c281ca25464b71ec262db0010f5a437c904`,
before the `table_watermark` field.

Logical contents: 42 ns of CPU time, 1024 bytes of memory, no plan metrics, and region
`4398046511105` (table `1024`, region number `1`) as the query load region and with the
sequence watermark `7`.

SHA-256: `668fbab89dc7614a05eb0579a0e8f16d25c3380a64ad8de4a62d1e3d38e7df96`.

Run the regression:

```shell
cargo nextest run -p common-recordbatch -E 'test(test_table_watermark_wire)'
```

The test checks that the fixture decodes to metrics without a table watermark and encodes back
to exactly the same bytes, so an older datanode makes the frontend keep the files of all tables
open, and that metrics with a watermark only add its key, which older frontends ignore.

## Reproduce the fixture

```shell
printf '%s' '{"elapsed_compute":42,"memory_usage":1024,"plan_metrics":[],"query_load_region_id":4398046511105,"region_watermarks":[{"region_id":4398046511105,"watermark":7}]}' \
  > legacy_record_batch_metrics.json
```
