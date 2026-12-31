# Per-scan sequence bounds (experimental)

`legacy.pb` freezes the #9975 draft payload for scan 3, region 1, exclusive
lower bound 7 (fields 1 and 2). Its extension name is `ScanSequenceBinding`.
The fixture test decodes and re-encodes it without an explicit upper bound.

An explicit upper vector uses field 3 **and** a distinct extension name,
`ScanSequenceRangeBinding`. An older reader must reject the unknown node,
not silently widen the range by discarding field 3. An empty explicit vector
is still explicit: lowering must fail on a missing region. The shared snapshot
is required even for an explicit range, and is the maximum permitted upper bound.

Run these nextest selections from the repository root:

- `cargo nextest run -p query --lib -E 'test(scan_sequence_binding) | test(apply_cached_snapshot)'` checks the local codec, optimizer and request construction.
- `cargo nextest run -p datanode --lib -E 'test(mito_scan_sequence_binding_splits_one_region)'` checks local and Flight reads plus a physical reset against Mito.
- `cargo nextest run -p tests-integration --lib -E 'test(frontend_flight_scan_sequence_binding)'` checks both Flight hops, including terminal metrics on `InsertIntoPlan` and sink readback.

These tests use current binaries. Before activation, verify mixed-version
Flight peers. A completed historical scan does not prove consumption through
the query snapshot. Read proofs alone do not establish atomicity between
sink writes and checkpoint publication.

Only direct Mito regions are admitted for bound scans in this prototype.
File scans cannot enforce these bounds and logical metric scans can change
region identity. Supporting another engine requires both exact range reads
and a verified mapping for the terminal region id.
