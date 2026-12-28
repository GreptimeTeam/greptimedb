# Legacy sketch rank queries

`legacy_rank.pb` was generated with the `greptime.v1.region.SketchQuery` schema
at greptime-proto revision `7d53b92f646416695132dcbad384746da8013da5`.
It ranks the Int32 value 42 with NULLs first, before the transform field existed.
New readers must use the identity transform and preserve the legacy encoding.
Old readers drop unknown fields, so callers requesting a transformed rank must
check the echoed operation before using the result.

Run the test with `cargo nextest run -p store-api -E 'test(test_rank_transform_wire)'`.
To reproduce the fixture, set `PROTO_ROOT` to the revision's `proto` directory.

```shell
printf '%s\n' 'rank { value { i32_value: 42 } population: RANK_POPULATION_ALL_ROWS_NULLS_FIRST }' |
  protoc --proto_path="$PROTO_ROOT" --encode=greptime.v1.region.SketchQuery \
    greptime/v1/region/sketch.proto > legacy_rank.pb
```
