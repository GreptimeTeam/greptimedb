# Remap manifest split phase compatibility

`requests.json` holds three hand-written mailbox `Instruction::RemapManifest` requests, not captured
from a release. They map region 1 of table 1024 to regions 2 and 3 and differ only in `split_phase`:
absent, as every release before the field sends it, then `Base` and `Delta`.

SHA-256: `5019172eb071f85dbdfc8de93ad338f71b95c9844e4cd66a37373d21c4d6c836`.

```shell
cargo nextest run -p common-meta -E 'test(test_remap_manifest_split_phase_wire)'
```

The test checks that each request decodes to its phase, encodes back to the same JSON, and still
decodes in the layout without the field. A datanode of that layout takes a split request for an
ordinary remap, which needs a staging region:

- It rejects `Base`, because the source is not staging yet.
- It answers `Delta` with the paths of an ordinary remap. They lack the prefix `split-delta-`, so the
  caller must check the prefix of every path in a `Delta` reply.
