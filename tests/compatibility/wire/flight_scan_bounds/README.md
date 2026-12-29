# Flight `GetFlightInfo` scan bounds

These v1 fixtures cover the internal Frontend-to-Datanode Flight command and reply.
They were encoded with `protoc` from the field definitions in
[`common-query`](../../../../src/common/query/src/request/batch_scan_bounds.rs).
An envelope carries the version in field 1 and the serialized body in field 2.
Field numbers and scalar presence are part of the contract.

- `request_v1.pb` asks about regions 0 and 1 of table 1024 in database `public`.
  The Arrow IPC schema pairs a nullable dictionary-encoded `host` tag (column 1)
  with a non-null millisecond timestamp `ts` (column 2). The DataFusion predicates
  are `host = 'web-1'` and `ts >= 1000` ms. The budget is 150,000 µs and 512 work units.
- `request_v1_first_key.pb` carries that same body plus field 9
  `first_key_column_id = 1`, asking each region in the batch for the first-key hint of
  column 1.
- `response_v1.pb` reports 8,192 rows and 65,536 scan-cost bytes for region 0,
  an unknown bound for region 1, and 12 work units for the batch.
- `response_v1_first_key.pb` carries the same entries, and region 0's entry also
  carries field 3 `first_key_range`: `min` and `max` are DataFusion
  `datafusion_common.ScalarValue` messages holding `Utf8 "a"` and `Utf8 "m"`.
  Region 1 stays without a hint.
- `response_v1_missing_consumed_work_units.pb` reports the same known bound for
  region 0 but omits the work count. Decoding must fail. An explicit zero is valid.

## The first-key hint is additive

Request body field 9 and region-entry field 3 sit on tags the v1 body did not use
before, so both directions stay compatible with peers that predate the hint:

- A datanode without the hint reads the body fields it knows, ignores field 9 and
  replies without a hint. A frontend without the hint ignores field 3 of each entry.
- Neither side may read the absent field as a zero or as an empty range. Absence means
  "no hint was requested" or "no hint is available", and both sides keep the bucket
  selection they had before the field existed.
- A frontend that asked for no hint, or asked for a column it never bound, drops the
  entry's hint on receipt; that entry keeps its bounds and the batch its work count.
- Dropping the new field re-encodes the old bytes exactly: request field 9 adds two
  trailing bytes (`48 01`) to a 337-byte fixture, and region 0's hint adds a 12-byte
  entry field (`1a 0a 0a 03 12 01 61 12 03 12 01 6d`) to a 35-byte fixture. An old peer
  that reads and rewrites a hint-carrying message therefore produces `request_v1.pb`
  and `response_v1.pb` unchanged.
- The hint is advisory. It only steers bucket selection on the frontend and is never
  used as a filter bound, so an unusable pair is dropped instead of narrowing a scan.

The tests check the frozen bytes in both directions. Run them from the repository root.

```shell
cargo nextest run -p common-query -E 'test(scan_bounds)'
```

`test_scan_bounds_frozen_first_key_fixtures_stay_additive` covers the two hint
fixtures: the extra field decodes, the message encodes back to the frozen bytes, and a
pre-hint rewrite of each fixture reproduces the corresponding v1 fixture.

`test_flight_scan_bounds_roundtrip_and_unimplemented_degradation` in
[`client`](../../../../src/client/src/region.rs) replays `response_v1_first_key.pb`
through a fake datanode: the hint survives only when the request declared column 1 and
asked for it, and the bounds survive either way.

## Reproduce the fixtures

The mirror schema below is not a shipped file. The envelope carries its body as opaque
bytes; declaring the payload as a message only lets `protoc` build and read it, and the
encoding is identical either way. Point the include paths at the `proto` directory of
greptime-proto revision `990f007ff720714a161216a28afb9e1a6afa5374` and at
`datafusion/proto-common/proto` of the GreptimeTeam datafusion fork revision
`3b867ce549509e2a22c182e0ac7777196010d4a5`.

```proto
syntax = "proto3";

package compat.flight_scan_bounds.v1;

import "datafusion_common.proto";
import "greptime/v1/common.proto";
import "greptime/v1/region/server.proto";

message RequestEnvelope {
  uint32 version = 1;
  BatchScanBoundsRequest payload = 2;
}

message ResponseEnvelope {
  uint32 version = 1;
  BatchScanBoundsResponse payload = 2;
}

message ColumnBinding {
  optional uint32 column_id = 1;
  optional greptime.v1.SemanticType semantic_type = 2;
}

message BatchScanBoundsRequest {
  greptime.v1.region.RegionRequestHeader header = 1;
  optional uint32 table_id = 2;
  repeated uint64 region_ids = 3;
  bytes expected_schema_ipc = 4;
  repeated ColumnBinding column_bindings = 5;
  repeated bytes filter_exprs_proto = 6;
  optional uint64 timeout_micros = 7;
  optional uint64 max_work_units = 8;
  optional uint32 first_key_column_id = 9;
}

message BatchScanBoundsResponse {
  repeated RegionScanBoundsEntry regions = 1;
  optional uint64 consumed_work_units = 2;
}

message RegionScanBoundsEntry {
  optional uint64 region_id = 1;
  RegionScanBounds bounds = 2;
  FirstKeyRange first_key_range = 3;
}

message RegionScanBounds {
  optional uint64 max_rows = 1;
  optional uint64 scan_cost_bytes = 2;
}

message FirstKeyRange {
  datafusion_common.ScalarValue min = 1;
  datafusion_common.ScalarValue max = 2;
}
```

With that file saved as `scan_bounds_v1.proto` and `PROTO_ROOTS` set to the two include
paths, each hint fixture is the v1 fixture round-tripped through `protoc` text format
with one block added:

```shell
protoc --proto_path=. $PROTO_ROOTS \
  --decode=compat.flight_scan_bounds.v1.RequestEnvelope scan_bounds_v1.proto \
  < request_v1.pb > request_v1.txt
# add `first_key_column_id: 1` to the payload, after `max_work_units: 512`
protoc --proto_path=. $PROTO_ROOTS \
  --encode=compat.flight_scan_bounds.v1.RequestEnvelope scan_bounds_v1.proto \
  < request_v1.txt > request_v1_first_key.pb

protoc --proto_path=. $PROTO_ROOTS \
  --decode=compat.flight_scan_bounds.v1.ResponseEnvelope scan_bounds_v1.proto \
  < response_v1.pb > response_v1.txt
# add to the first `regions { }` entry, after its `bounds { }`:
#   first_key_range {
#     min { utf8_value: "a" }
#     max { utf8_value: "m" }
#   }
protoc --proto_path=. $PROTO_ROOTS \
  --encode=compat.flight_scan_bounds.v1.ResponseEnvelope scan_bounds_v1.proto \
  < response_v1.txt > response_v1_first_key.pb
```

SHA-256 of the hint fixtures:

- `request_v1_first_key.pb`:
  `6556baa6f3ac4f189c924170a4091c93cb76f4dba36afe7dc6d54b9c00b3f822`
- `response_v1_first_key.pb`:
  `6c46212fe1366f3c8d71a68c137254bb72f1529a15f73e151f34a717fba912c3`
