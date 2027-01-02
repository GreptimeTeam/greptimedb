# Profiling CPU

## HTTP API
When the server is started with a user provider, add `-u <username>:<password>` to the `curl` commands below.

Sample at 99 Hertz, for 5 seconds, output report in [protobuf format](https://github.com/google/pprof/blob/master/proto/profile.proto).
```bash
curl -X POST -s '0:4000/debug/prof/cpu' > /tmp/pprof.out
```

Then you can use `pprof` command with the protobuf file.
```bash
go tool pprof -top /tmp/pprof.out
```

Sample at 99 Hertz, for 60 seconds, output report in flamegraph format.
```bash
curl -X POST -s '0:4000/debug/prof/cpu?seconds=60&output=flamegraph' > /tmp/pprof.svg
```

Sample at 49 Hertz, for 10 seconds, output report in text format.
```bash
curl -X POST -s '0:4000/debug/prof/cpu?seconds=10&frequency=49&output=text' > /tmp/pprof.txt
```

## Attribute CPU samples to HTTP SQL statements (experimental)

On Linux x86-64, build `greptime` with `--features query-token` and start
standalone with `GREPTIME_EXPERIMENTAL_QUERY_TOKEN=1`. The server logs one
`execution_ref` per statement alongside its one-based `statement_number` and
`request_id`. Match the latter to the `x-greptime-request-id` response header. This process-local number is the `query_id`
label in CPU profiles, not a distributed query ID or a SQL fingerprint.
Correlate it only within the same server process lifetime. Neither the label
nor the execution reference contains SQL text.

Start a capture while the workload is running. Save the protobuf to inspect
multiple views without executing the SQL again:

```bash
curl -fsS -X POST 'localhost:4000/debug/prof/cpu?seconds=30' -o cpu.pb
go tool pprof -tags cpu.pb
go tool pprof -tagroot=query_id -http=localhost:8080 cpu.pb
# Replace 55 with a captured execution reference.
go tool pprof -tagfocus='query_id=^55$' -relative_percentages -top cpu.pb
# Which statements ran through a matching function?
go tool pprof -focus='regexpreplace' -tags cpu.pb
```

The default SVG keeps the thread and stack view. For a new capture grouped
by execution, request:

```bash
curl -fsS -X POST 'localhost:4000/debug/prof/cpu?seconds=30&output=flamegraph&group_by=query_id' -o by-query.svg
```

`query_id=55` filters the SVG to samples for that execution in the **new**
capture (404 if none). Both options require `output=flamegraph` and return 501 when attribution is disabled. There is no
server-side history. Short queries may not be sampled. Widths reflect sample
counts, not exact CPU accounting; signal delivery can bias thread shares.

Attribution covers ordinary `/v1/sql` statement and result-stream polls and
DataFusion tasks spawned via `JoinSetTracer`. If another tracer is installed,
query attribution disables itself. Direct Tokio spawns, parallel Mito scans
outside these tasks, shared prefetch, remote nodes, parsing and response
serialization may be unlabeled. Unlabeled does not imply background work.
