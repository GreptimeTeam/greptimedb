# Table warmup wire fixture

This fixture pins RegionRequest field 27. The warmup request carries two region IDs and
a half-open interval with nanosecond precision.
A newer datanode still accepts the earlier requests. Upgrade datanodes before
frontends that send the new operations.

Regenerate with PROTO_ROOT pointing at the updated proto directory.

```sh
echo 'warmup_table { region_ids: 4398046511105 region_ids: 4398046511106 time_range { start: -1 end: 123456789 } }' | protoc -I "$PROTO_ROOT" --encode=greptime.v1.region.RegionRequest greptime/v1/region/server.proto >warmup_table.pb
cargo nextest run -p store-api test_warmup_wire
```
