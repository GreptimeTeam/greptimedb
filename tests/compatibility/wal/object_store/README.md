# Object store WAL object fixtures

Frozen objects of the object store WAL, checked by the format tests in
`src/log-store/src/object_store_wal/format.rs`, which never rewrite them:

```shell
cargo nextest run -p log-store -E 'test(/test_format_.*_fixture/)'
```

## `release_record.wal`

A version 1 object, sequence 3, holding entry `(3 << 20) | 1` of region 1 and, as the single
entry of the reserved region `u64::MAX` at the same position, the release records of region
`(2, 1)` through `(2 << 20) | 1` and of region `(3, 0)` in full. A reader that predates
release records decodes it as an ordinary version 1 object. 272 bytes, SHA-256
`7e8de4d50142f3b48c97a24f20744ee9c0d56f843daf3a36d00ba9b465a5d4b5`.

## `lz4_segment.wal`

A version 2 object, sequence 42, epoch 5, extending object 40 of epoch 4, reclaim boundary 37.
Entry `(42 << 20) | 1` of region `(1, 1)` is 1,000 bytes of `Q`, and its segment is an LZ4 block.
The entry of region `(1, 2)` at the same position is `two`, and its segment is raw. Each footer
entry ends with the length and the CRC32 of the raw segment. 276 bytes, SHA-256
`4964bcd544b57a7b8bb3db1918a3f40f0af24d05b6c35fdc857398348b5728dd`.

The writer stores segments below 8 KiB raw, a bound that is not part of the format. A reader has
to accept the short LZ4 block of this object.

A store that knows only version 1 refuses the object at open with
`unsupported format version 2, expected version 1`.

The script below wrote the object from the layout, LZ4 block included, without the encoder of
`log-store`. The test decodes it and does not compare it with the output of the encoder: a new
version of the LZ4 library may compress the same segment to other bytes.

```python
import struct, zlib

ENTRY = 42 << 20 | 1

def segment(region, payload):
    return struct.pack(">QIQI", region, 1, ENTRY, len(payload)) + payload

long, short = segment(1 << 32 | 1, b"Q" * 1000), segment(1 << 32 | 2, b"two")
# 25 literals, a match of 994 bytes at offset 1, then the last 5 bytes as literals.
block = b"\xff\x0a" + long[:25] + b"\x01\x00" + b"\xff\xff\xff\xd2" + b"\x50" + long[-5:]

header = b"GTWALOBJ" + struct.pack(">HQQQQQ", 2, 42, 5, 40, 4, 37)
body = header + struct.pack(">I", zlib.crc32(header))
footer = struct.pack(">I", 2)
for region, raw, stored in [(1 << 32 | 1, long, block), (1 << 32 | 2, short, short)]:
    footer += struct.pack(">QQQIQQIQI", region, ENTRY, ENTRY, 1, len(body), len(stored),
                          zlib.crc32(stored), len(raw), zlib.crc32(raw))
    body += stored
location = struct.pack(">QQI", len(body), len(footer), zlib.crc32(footer))
checksum = zlib.crc32(body + footer + location + b"GTWALTRL")
with open("lz4_segment.wal", "wb") as file:
    file.write(body + footer + location + struct.pack(">I", checksum) + b"GTWALTRL")
```
