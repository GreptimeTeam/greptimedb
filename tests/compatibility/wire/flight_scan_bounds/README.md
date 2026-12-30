# Flight `GetFlightInfo` scan bounds

These v1 fixtures cover the internal Frontend-to-Datanode Flight command and reply.
They were encoded with `protoc` before the schema moved from
[`common-query`](https://github.com/GreptimeTeam/greptimedb/blob/24f79cb6e54bf5e06d5a50ffcc3cdef4d32d1fc9/src/common/query/src/request/batch_scan_bounds.rs)
to [`greptime-proto`](https://github.com/GreptimeTeam/greptime-proto/blob/main/proto/greptime/v1/region/server.proto).
An envelope carries the version in field 1 and the serialized body in field 2.
Field numbers and scalar presence are part of the contract.

- `request_v1.pb` asks about regions 0 and 1 of table 1024 in database `public`.
  The Arrow IPC schema pairs a nullable dictionary-encoded `host` tag (column 1)
  with a non-null millisecond timestamp `ts` (column 2). The DataFusion predicates
  are `host = 'web-1'` and `ts >= 1000` ms. The budget is 150,000 µs and 512 work units.
- `response_v1.pb` reports 8,192 rows and 65,536 scan-cost bytes for region 0,
  an unknown bound for region 1, and 12 work units for the batch.
- `response_v1_missing_consumed_work_units.pb` reports the same known bound for
  region 0 but omits the work count. Decoding must fail. An explicit zero is valid.

The tests check the frozen bytes in both directions. Run them from the repository root.

```shell
cargo nextest run -p common-query -E 'test(scan_bounds)'
```
