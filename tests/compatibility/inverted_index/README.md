# Single-FST compatibility fixture

`single-fst.bin` is a V1 inverted index blob written by the unpartitioned
writer at 8ddcc04bb51ec28f1da4ee32651f747044fa3d1a. Input column `x` contains
`a`, `b`, `a`, `c` with one row per segment and Roaring postings.
The test compares the default writer byte for byte and checks that a query
against the frozen blob returns segments 0 and 2.

Run `cargo nextest run -p index -E 'test(test_single_fst_compatibility)'`.
