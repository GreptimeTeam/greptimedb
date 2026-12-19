# Private split manifest acknowledgements

`legacy_apply_reply.json` is generated in the `InstructionReply::ApplyStagingManifests`
layout at `45ae883a33e222ea6c884d215c881a3876b4e914`, not captured from a release.
It reports success for table 1024, region 1. An older datanode can send this reply
when only the partition expression matches, without importing any files. A private
split therefore requires a separate request and reply for both base and delta.

SHA-256: `fc8bc86001d60d6f6efea777d85a96d438fdac5c243e74fdcd50edba09315af5`.

```shell
printf '%s' '{"type":"apply_staging_manifests","replies":[{"region_id":4398046511105,"ready":true,"exists":true,"error":null}]}' > legacy_apply_reply.json
```

Run the wire and mailbox regressions:

```shell
cargo nextest run -p common-meta -p datanode -p meta-srv -E 'test(test_private_split_manifest) | test(test_private_split_requires_all_target_acknowledgements)'
```
