# SyncColumns wire compatibility

Generated from greptime-proto revision `990f007ff720714a161216a28afb9e1a6afa5374`.
The legacy message contains a tag with column ID 2 and no explicit primary key.
Use the proto directory of that revision as `PROTO_ROOT`.

```sh
echo 'column_defs { column_def { name: "host" data_type: STRING semantic_type: TAG } column_id: 2 }' |
  protoc -I "$PROTO_ROOT" --encode=greptime.v1.region.SyncColumns greptime/v1/region/server.proto > legacy.pb
cargo nextest run -p store-api -E 'test(test_sync_columns_wire)'
```
