# Flownode heartbeat compatibility

The optional `__flow_execution` extension carries a JSON map keyed by flow ID.
Old receivers use the unchanged `flow_stat` fields. Missing or malformed
extensions do not invalidate the heartbeat. No execution history is persisted.

Run `cargo nextest run -p flow -E 'test(test_flow_execution_heartbeat_wire)'`.
Reproduce the legacy-shaped fixture with `PROTO_ROOT` pointing at the `proto`
directory of greptime-proto `d5ada1edcb7d23eab0bc8bbb9f0cced42408e250`:

```sh
printf '%s\n' 'flow_stat { flow_last_exec_time_map { key: 1 value: 100 } }' \
  'extensions { key: "plugin" value: "unchanged" }' |
  protoc --proto_path="$PROTO_ROOT" --encode=greptime.v1.meta.HeartbeatRequest \
    greptime/v1/meta/heartbeat.proto > legacy_heartbeat.pb
```
