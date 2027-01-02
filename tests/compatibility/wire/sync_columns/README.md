# SyncColumns wire compatibility

Generated from greptime-proto revision `990f007ff720714a161216a28afb9e1a6afa5374`.
The legacy message contains a tag with column ID 2 and no explicit primary key.
Use the proto directory of that revision as `PROTO_ROOT`.

```sh
echo 'column_defs { column_def { name: "host" data_type: STRING semantic_type: TAG } column_id: 2 }' |
  protoc -I "$PROTO_ROOT" --encode=greptime.v1.region.SyncColumns greptime/v1/region/server.proto > legacy.pb
cargo nextest run -p store-api -E 'test(test_sync_columns_wire)'
```

The explicit fixture uses greptime-proto revision
`dac8ca8ef427d579150fa6168a3e0abd1f0ef289`. Its key order differs from schema
order. Set `PROTO_ROOT` to that revision's proto directory.

```sh
protoc -I "$PROTO_ROOT" --encode=greptime.v1.region.SyncColumns greptime/v1/region/server.proto > explicit.pb <<'PROTO'
column_defs { column_def { name: "host" data_type: STRING semantic_type: TAG } column_id: 2 }
column_defs { column_def { name: "rack" data_type: STRING semantic_type: TAG } column_id: 3 }
primary_key: [3, 2]
PROTO
```
