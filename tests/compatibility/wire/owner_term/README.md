# Owner term wire compatibility

Metasrv sends the ownership term of a region route to datanodes in region leases and in the
instructions that open, downgrade, upgrade and close regions during a migration. A route without a
term adds nothing to either.

## `granted_region.pb`

A `greptime.v1.meta.GrantedRegion` lease with an `ownership` (field 4):

- Region `4398046511105` (table `1024`, region number `1`), role `DowngradingLeader`.
- Owner term `1766880000000`, leader start term `1766793600000`.

SHA-256: `1ae3634b56007114fac2a5232af1267198f01820e03317aa32654a84a00fa5bf`.

The [legacy region lease fixture](../candidate_lease_id/README.md) covers a lease without the
field: it still decodes and encodes to the same bytes.

With `PROTO_ROOT` pointing to the `proto` directory of a greptime-proto revision that has the
field:

```shell
printf '%s\n' \
  'region_id: 4398046511105' \
  'role: DowngradingLeader' \
  'ownership { owner_term: 1766880000000 leader_start_term: 1766793600000 }' |
  protoc --proto_path="$PROTO_ROOT" --encode=greptime.v1.meta.GrantedRegion \
    greptime/v1/meta/heartbeat.proto > granted_region.pb
```

## `legacy_instructions.json`

A generated JSON array, not a capture from a released binary: one `OpenRegions`, `CloseRegions`,
`DowngradeRegions` and `UpgradeRegions` instruction, each for region `4398046511105`, in the layout
that `common_meta::instruction` writes at GreptimeDB `v1.3.3`, before the `owner_term` field.

SHA-256: `b865309a6df543b227cab692f7fa4944eb2dc43f6fba818f59a58cba5e9d72f6`.

Run the regressions:

```shell
cargo nextest run -p store-api -p common-meta -E 'test(test_granted_region_ownership_wire) | test(test_instruction_owner_term_wire)'
```

The instruction test checks that the fixture decodes to instructions without a term and encodes
back to exactly the same bytes, and that a term only adds its own key to each region. The types of
`v1.3.3` do not deny unknown fields, so a datanode of that release ignores the key.
