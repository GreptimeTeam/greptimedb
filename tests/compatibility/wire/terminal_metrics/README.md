# Terminal record-batch metrics wire compatibility

`legacy_record_batch_metrics.json` is the JSON a Frontend serializes into the trailing Flight
`Metrics` message for a query's terminal `RecordBatchMetrics`, written by a build that predates the
scan-identity transport. It is a generated legacy-shaped payload, not a capture from a released
binary.

Logical contents: 184 µs of CPU, no measured memory, one `MergeScanExec` plan line reporting 1024
output rows, the query-load region, and the region's proved watermark 42.

The payload states none of the three fields this build adds to that message:

- `RecordBatchMetrics::foreign_file_row_creators` — the creators of the files the read delivered
  rows from;
- `RecordBatchMetrics::observed_slices` — the `(region, partition expression)` pairs the read
  completed;
- `RegionWatermarkEntry::visible_foreign_file_creators` — the creators of the files the region had
  visible when the read opened it.

A payload without them is a build that states nothing about them, not one that states "none": the
reader must see `None` / the empty list, while the affirmative `Some(vec![])` this build writes
stays an empty array on the wire. Omitting the fields again on write is what keeps the bytes an
earlier build read byte-identical. Both directions are checked by the client that decodes the
message:

```shell
cargo nextest run -p client -E 'test(test_terminal_metrics_scan_identity_wire)'
```

## Reproduce the fixture

With this crate's writer and the three fields unset, serialize the same metrics:

```rust
let metrics = RecordBatchMetrics {
    elapsed_compute: 184_000,
    plan_metrics: vec![PlanMetrics {
        plan: "MergeScanExec: table=greptime.public.cpu, regions=4398046511105".to_string(),
        plan_name: "MergeScanExec".to_string(),
        level: 0,
        metrics: vec![("output_rows".to_string(), 1024)],
        native: None,
    }],
    query_load_region_id: Some(4_398_046_511_105),
    region_watermarks: vec![RegionWatermarkEntry {
        region_id: 4_398_046_511_105,
        partition_expr: None,
        watermark: Some(42),
        visible_foreign_file_creators: None,
    }],
    observed_slices: Vec::new(),
    foreign_file_row_creators: None,
    ..Default::default()
};
std::fs::write(
    "legacy_record_batch_metrics.json",
    serde_json::to_vec(&metrics).unwrap(),
)
.unwrap();
```

The test asserts the writer still produces exactly those bytes for the decoded value, so a build
that states nothing keeps the payload an earlier build read.
