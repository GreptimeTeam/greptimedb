# `RecordBatchMetrics` estimated rows compatibility

Two JSON fixtures exercising the `PlanMetrics::estimated_rows` field sent inside
Flight `app_metadata` (`RecordBatchMetrics`) from Datanode to Frontend:

- `legacy_record_batch_metrics.json`: a `common_recordbatch::adapter::RecordBatchMetrics`
  payload written before `PlanMetrics::estimated_rows` existed (`66086a95`).
  SHA-256: `27b2f97b2a4d59c4c7424f6db3d3403e2a6b8503fdbf2ca5696e7bd2dd30c1f7`.
- `estimated_rows_record_batch_metrics.json`: the same two-operator Stage 1 metrics
  payload carrying `Inexact(10)` on `ProjectionExec` and `Exact(3)` on `RegionScanExec`.
  SHA-256: `d2c1e756f88e909623381dbaf9f0380af1ce0d8a7ae210d2cf43dec0f4482288`.

Run the regression:

```shell
cargo nextest run -p common-recordbatch -E 'test(test_record_batch_metrics_estimated_rows_wire)'
```

The test verifies that:

1. `legacy_record_batch_metrics.json` decodes with `estimated_rows == None` on every
   plan node and re-encodes byte-for-byte identically when `estimated_rows` is absent.
2. `estimated_rows_record_batch_metrics.json` decodes `Inexact(10)` and `Exact(3)`,
   round-trips identically, and still decodes cleanly through a pre-`estimated_rows`
   `RecordBatchMetrics` layout during rolling upgrades.
