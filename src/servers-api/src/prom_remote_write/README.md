# Prometheus Remote Write

This module decodes Prometheus remote write requests and converts them into
Greptime row insert requests.

## Remote Write V2

Remote write v2 enters through `remote_write_v2` in
`src/servers/src/http/prom_store.rs`.

```mermaid
flowchart TD
    A["HTTP /v1/prometheus/write"] --> B["remote_write_v2"]
    B --> C["decode_remote_write_v2"]
    C --> D["borrow symbols and time-series bytes"]
    D --> E["decode leaf messages and build rows"]

    E --> F{"Retained exemplars?"}
    F -->|No| G["write_prometheus_v2_rows_with_progress"]
    F -->|Yes| H["exemplar::write"]
    G --> I["sample / native histogram writes"]
    H --> I
    H --> J["exemplar writes: &lt;phy&gt;_metrics_exemplar"]
    I --> K["written headers and counters"]
    J --> K
```

The `decode` codec metric covers decompression and the borrowed request
envelope. The `convert` metric covers per-series scans, leaf prost decoding,
validation, and row construction.

The conversion step produces sample and histogram `ContextReq`s plus validated
`ExemplarRequests`:

- samples keep the existing sample table name and can use the metric-engine
  physical table path and pending rows batcher;
- native histograms keep the existing metric table name;
- `exemplar::write` groups exemplars by database and requested physical table for
  authorization, prepares source tables, and tracks progress for each kind of write.

Accompanying source sample and histogram writes must succeed before exemplars
are written. A source write failure skips the request's exemplars while unrelated
metric writes proceed independently. Exemplar-only inputs remain supported for
existing logical metric tables.

Exemplar persistence is disabled by default and requires both
`prom_store.store_exemplars = true` and metric-engine ingestion
(`prom_store.with_metric_engine = true`) with logical metric-engine source
tables. When storage is disabled, v1 and v2 check each exemplar field's wire
type and length, then skip its contents without parsing the embedded message.
Both count skipped exemplars in `greptime_servers_exemplars_dropped_total`.
Disabling writes leaves existing suffixed tables queryable via `query_exemplars`.

Each physical metric table `<phy>` and its Narthex histogram companion
`<phy>_metrics_native_histogram` share `<phy>_metrics_exemplar` in the same database.
The exemplar table uses Mito storage with sparse primary keys and append mode.
Remote Write v1 uses the same exemplar write path.

Exemplar-owned labels are stored in a JSON2 field named
`<default_column_prefix>_exemplar_labels`. The default name is
`greptime_exemplar_labels`; an empty prefix produces `exemplar_labels`.

Native histogram rows follow the same metric-engine switch as samples. They do
not use the pending rows batcher yet because the batcher assumes the classic
timestamp + Float64 value + string tags shape.

Each histogram row stores one Struct field named
`<default_column_prefix>_native_histogram`. The default name is
`greptime_native_histogram`; an empty prefix produces `native_histogram`.

- common scalar children: `schema`, `zero_threshold`, `sum`, `reset_hint`,
  `start_timestamp`;
- count children: `count_i64` / `zero_count_i64` or `count_f64` / `zero_count_f64`;
- list children for custom values, spans, and positive/negative buckets;
- original Prometheus labels as Greptime tags.

The v2 response reports sample, histogram, and exemplar counts in Prometheus
remote-write headers. With exemplar storage enabled, exemplar counts reflect
confirmed storage writes, including partial writes on error. Conversion drops
invalid exemplar observations and excludes them from the count.

With exemplar storage disabled, a v2 HTTP success response (`204 No Content`, or
`202 Accepted` when async batching accepts rows) reports the request's discarded
exemplar count in `X-Prometheus-Remote-Write-Exemplars-Written`. Prometheus thus
treats both mixed and exemplar-only batches as successful. The count includes
entries with malformed contents because the decoder skips the embedded message
without validating it. To monitor v2 drops, use
`greptime_servers_exemplars_dropped_total{protocol="prometheus_v2"}`.

Only HTTP success responses acknowledge discarded exemplars. Error responses
report only exemplars actually written, and PostgreSQL `COPY FROM STDIN` row
counts exclude discarded exemplars.
