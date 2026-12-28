# Region owner manifest fixtures

Frozen region manifests with the owner of the region, checked by the manifest tests in
`src/mito2/src/manifest/action.rs`, which never rewrite them:

```shell
cargo nextest run -p mito2 -E 'test(test_region_owner_fixtures) | test(test_region_owner_old_shape_compat)'
```

The first test decodes both files. It requires the encoder to reproduce `delta.json` byte for byte,
except for the newline at the end of the file, and the `owner` of `checkpoint.json` exactly; the
rest of the checkpoint embeds region metadata, whose encoding may gain compatible fields. The second
test decodes both files with shapes that do not know the owner, which must ignore it. What those
shapes write back must decode without an owner, and a manifest without an owner must encode exactly
as they do.

## `delta.json`

A delta with one edit. It carries committed sequence `(1 << 40) + 5` and an owner: term
`(1 << 32) + 5`, written by node 2 in epoch 1762732800000. 279 bytes,
SHA-256 `7577506e472a16542012756786cc11e26dc477a520b7e2dcaae37f3620068fb7`.

## `checkpoint.json`

A checkpoint of version 7 holding the same owner, flushed entry id `1 << 32`, no files, and the
region metadata of `basic_region_metadata` in `src/mito2/src/manifest/tests/utils.rs`.
1,118 bytes, SHA-256 `f77c8ffc3c93ca4fbde82656ed472f498e1d637d70f954120de79ca32f1784d3`.
