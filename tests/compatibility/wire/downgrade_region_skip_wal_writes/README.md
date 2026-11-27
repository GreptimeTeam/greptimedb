# Downgrade region reply compatibility

`legacy_downgrade_regions_reply.json` is a generated legacy-shaped JSON fixture, not a capture
from a released binary: a datanode's `InstructionReply::DowngradeRegions` in the layout that
`common_meta::instruction` writes at GreptimeDB commit
`9aebf3a8213c9c7fc13f5e6d2926d1ad1f73b22c`, before the `has_skip_wal_writes` field. That
commit's `test_serialize_instruction_reply` pins the same layout.

Logical contents: one reply for region `4398046511105` (table `1024`, region number `1`), which
exists and was downgraded at last entry id `7`, with no metadata entry id and no error.

SHA-256: `dfd141978f9841e1ba27780d0beb491da7bb3a2682786c3846914a8e6ab5cb3c`.

Run the regression:

```shell
cargo nextest run -p common-meta -E 'test(test_has_skip_wal_writes_wire)'
```

The test checks that the fixture decodes to a reply without the flag and encodes back to exactly
the same bytes, so a reply without the flag keeps the pre-field layout of the commit above, and
that a reply with the flag writes it under its own key and decodes in that pre-field layout.

## Reproduce the fixture

```shell
printf '%s' '{"type":"downgrade_regions","replies":[{"region_id":4398046511105,"last_entry_id":7,"metadata_last_entry_id":null,"exists":true,"error":null}]}' \
  > legacy_downgrade_regions_reply.json
```
