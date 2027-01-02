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

## Attribute CPU samples to HTTP SQL and PromQL queries (experimental)

The SIGPROF query-label callback currently runs on Linux only. Build `greptime`
with `--features query-token` and set `GREPTIME_EXPERIMENTAL_QUERY_TOKEN=1`
when starting standalone or each node you want to profile.

Save the `x-greptime-query-id` response header. Its UUID matches the `query_id`
in the execution log and the CPU profile. Statements in one request share the
UUID; `statement_number` starts at one. If the HTTP timeout layer returns a 408
without the header, look for `HTTP query execution` in the Frontend log. It
records the UUID, statement number and trace context when available, not the
SQL text.

`physical_plan` contains DataFusion's default indented display of the optimized
physical plan. It is **not redacted**. Plans can contain literals, identifiers,
paths and filter expressions. Review or sanitize the profile before sharing it.
PromQL can expand one selector into several metric queries. They keep the
same Query ID and statement number, with each sample labeled by the plan of
its own execution. If an execution has no plan or retries with a different
plan, its samples omit the plan label.
The label describes the local execution, not the operator running at that instant.

In distributed mode, capture `/debug/prof/cpu` on the node doing the work.
A Frontend profile can show `MergeScanExec`; it does not contain the plans
executed on Datanodes. Filter a Datanode profile by the same UUID to see its
local region plans and stacks. Each node samples independently. If the caller
did not forward a statement number, the Datanode omits that label. In standalone,
a single capture can contain both kinds of plans under one UUID.

The profiler keeps query metadata until the statement, result stream and
traced child tasks finish. During a capture, completed entries remain available
until report generation or cancellation. This does not extend the lifetime of
`SHOW PROCESSLIST` entries or retain execution plans or query text.

Start a capture while the workload is running. Save the protobuf to inspect
multiple views without executing the query again:

```bash
curl -fsS -X POST 'localhost:4000/debug/prof/cpu?seconds=30' -o cpu.pb
go tool pprof -tags cpu.pb
# Inspect the physical plan for one UUID:
go tool pprof -tagfocus='query_id=^019536ea-6a62-7ee1-bf18-321080f120c2$' -tags cpu.pb
go tool pprof -tagroot=query_id -http=localhost:8080 cpu.pb
# Replace the example UUID with a captured query_id.
go tool pprof -tagfocus='query_id=^019536ea-6a62-7ee1-bf18-321080f120c2$' -relative_percentages -top cpu.pb
# Which statements ran through a matching function?
go tool pprof -focus='regexpreplace' -tags cpu.pb
```

The default SVG keeps the thread and stack view. For a new capture grouped
by Query ID, request:

```bash
curl -fsS -X POST 'localhost:4000/debug/prof/cpu?seconds=30&output=flamegraph&group_by=query_id' -o by-query.svg
```

Use `group_by=physical_plan` for physical plan → Query ID → thread → stack.
Queries without a plan still appear by ID. `query_id=<uuid>` filters
the SVG to samples for that request in the **new** capture (404 if none).
Grouping and filtering require `output=flamegraph` and return 501 when
attribution is disabled. There is no server-side history. The server tracks up
to 65,536 active executions and retains up to 65,536 completed executions per
capture. These limits count executions, not bytes of plan text. Overflow can
leave samples unlabeled.
Short queries may not be sampled. Widths reflect sample
counts, not exact CPU accounting; signal delivery can bias thread shares.

Attribution covers ordinary `/v1/sql` and PromQL instant/range query polls,
result streams, DataFusion tasks spawned via `JoinSetTracer` and local or remote
region reads submitted through `spawn_query`. If another tracer is installed,
query attribution disables itself. Direct Tokio spawns, parallel Mito scans
outside these tasks, shared prefetch, parsing and response
serialization may be unlabeled. Unlabeled does not imply background work.
