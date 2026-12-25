# RawSeriesSource Substrait payloads

Both files are independently hand-authored protobuf payloads for
`greptime_proto::substrait_extension::RawSeriesSource` from greptime-proto #349
(revision `9b1dbfb`), not captures from a released binary. The message is
unchanged: version=1, metric_name=2, tags=3 (repeated), fields=4 (repeated), and
version 2 is a new value of `version`. Both encode the tags `z`, `a` and the
fields `value_b`, `value_a` in deliberately unsorted order. Substrait carries
the child plan separately.

The owning promql tests decode these immutable fixtures, check binding and schema
order, and compare exact re-encoding; they also check unsupported versions,
truncated bytes, and restoration of a real table-scan child.

```shell
cargo nextest run -p promql -p substrait@1.4.0-beta.1 -E 'test(raw_series_source)'
```

`v1_payload.hex` is version 1 with metric `http_requests_total` in the binding:
`08 01`, `12 13` plus UTF-8 metric bytes, `1a 01 7a`, `1a 01 61`, `22 07` plus
`value_b`, `22 07` plus `value_a`. SHA-256 of the hex file including its trailing
newline: `5d748968ec8817762b63b6d3d0127fd7c9f606c05c25ac88aa0c2bc8700eae51`.

`v2_payload.hex` is version 2, which carries no metric name; the empty name is the
absent field 2. A reader that knows version 2 takes the logical table ids from the
`__table_id` constraint of the child scan it restores and resolves them in one
catalog lookup, so no name travels and nothing is resolved per chunk. Its bytes
are version 1's with that head replaced, 26 bytes against 47: `08 02`,
`1a 01 7a`, `1a 01 61`, `22 07` plus `value_b`, `22 07` plus `value_a`. SHA-256
of the hex file including its trailing newline:
`078aa53a126c2c3d555635fc64370b81da1e87da232863c781f358417fff2f97`.

A version 2 binding that also carries a name contradicts itself and is refused. An
older build receives this payload and rejects it with `Unsupported RawSeriesSource
version: 2`, so a plan carrying one needs frontends and regions that know version
2; fixed names still write version 1. Neither fixture demonstrates mixed-version
fallback, distributed acceptance, or an upgrade in either direction.
