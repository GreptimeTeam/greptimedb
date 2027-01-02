# Clear cache wire fixture

This fixture pins RegionRequest field 28 for clearing memory caches. Upgrade
datanodes before frontends that send the new request.

Regenerate with PROTO_ROOT pointing at the updated proto directory.

```sh
echo 'clear_cache { cache_name: "memory" }' | protoc -I "$PROTO_ROOT" --encode=greptime.v1.region.RegionRequest greptime/v1/region/server.proto >clear_cache.pb
cargo nextest run -p store-api test_clear_cache_wire
```
