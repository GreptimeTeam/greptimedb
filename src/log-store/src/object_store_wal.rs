// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Durable primitives of a WAL that stores entries as immutable object store
//! objects.
//!
//! Entries of many regions are batched into a single object, written once and
//! never mutated afterwards. An object is laid out as
//!
//! ```text
//! header | segment (region 1) | ... | segment (region N) | footer | trailer
//! ```
//!
//! The header carries the magic `GTWALOBJ`, the format version, the object
//! sequence, the epoch of the instance that wrote the object, the link to the
//! object it extends, the reclaim boundary, and a CRC32 of the header. Each
//! segment holds the entries of exactly one region, ordered by entry id, and
//! segments are ordered by region id. The footer indexes every segment with its region id, entry id
//! range, byte range and CRC32. The fixed-size trailer points at the footer and
//! carries the CRC32 of the footer and of the whole object, so a reader locates
//! the footer by reading the fixed-length trailer at the end of the object.
//!
//! In format version 1 segments are stored raw. In version 2 a segment is
//! stored raw or as one LZ4 block of its raw bytes, and its footer entry ends
//! with the length and the CRC32 of the raw segment. The raw length equals the
//! stored length for a raw segment and is above it, up to 16 MiB, for a
//! compressed one. The writer compresses a segment of 8 KiB to 16 MiB if that
//! leaves at most 85% of its length. Every other CRC32 covers the bytes as
//! stored. Both versions are read; `compress_segments` selects the version of
//! the objects a store writes, its start object included. A store that knows
//! only version 1 does not open a prefix in which it lists a version 2 object.
//!
//! Object sequences increase monotonically within one prefix and may leave
//! gaps, so recovery continues after the largest sequence present. An object is
//! created conditionally: rewriting a sequence with the content it already
//! holds is a no-op at the object store, while different content under a taken
//! sequence is a conflict. A create can fail with an unknown outcome and its
//! object can still appear, so objects form a chain: every object links to the
//! object it extends by sequence and epoch, and recovery replays only the chain
//! that ends at the complete object with the largest epoch and sequence. An
//! object is complete when every link on its chain names a present object of
//! the recorded epoch, back to an object that starts the chain or to a link
//! below the reclaim boundary of the object. Objects off the chain are
//! orphans, which are never replayed but keep their sequences. Each open
//! writes an object without segments above every present object before it
//! accepts writes, and its epoch is one above the sequence of that object, so
//! no two instances share an epoch and a late object of an earlier instance
//! never ends the chain.
//! Opening rejects a selected chain below the maximum listed epoch before
//! writing its start object. `accept_missing_history` permits an explicit
//! recovery with possible acknowledged data loss; remote readers never accept
//! this fallback.
//!
//! With the cluster acceptance plugin registered, the datanode installs a
//! node-lease I/O permit before opening regions. OSS registers no such plugin.
//! New creates and deletes check the permit immediately before issuance;
//! already issued operations may finish. Expiry fails unacknowledged durable
//! batches and pauses the acknowledged enqueued backlog until renewal. Stop
//! drops that backlog if the lease expires and still waits for issued deletes.
//! The next flush timer tick detects expiry, including during stop; detection
//! can take one configured flush interval plus actor scheduling delay.
//! Standalone stores do not install a permit. Startup's initial create and its
//! withdrawal on missing history are exempt, so startup needs no heartbeat.
//!
//! The reclaim boundary of an object states that every object with a lower
//! sequence was fully flushed when the object was sealed, so the chain need
//! not reach below it. Every present object below the boundary of the last
//! indexed object is deleted, on the chain or not. A region that is dropped,
//! or whose entries are all made obsolete, is released: a release record of
//! the region goes into an object sealed at once, as the single entry of a
//! segment of a reserved region id.
//! Closing a region can instead queue a release through a safe entry id;
//! queued records share the next sealed object, including a release-only
//! object while idle. Acceptance does not wait for persistence, so a crash
//! before sealing may retain extra history. Recovery reads release segments
//! of the chain and seeds the obsolete watermarks from them, so a store
//! opened later collects the objects of a region that is never opened again.
//! [`ObjectStoreLogStore::unreleased_regions`] lists the regions that still
//! hold unreleased entries, so that a caller can release those of regions
//! that no longer need them.
//!
//! Recovery lists the objects, reads and verifies only the header, trailer and
//! footer of each, and indexes the footers of the chain in sequence order to
//! rebuild the object catalog, which rejects a sequence it already holds. Of
//! the segments it reads only those of release records, and one that does not
//! decode fails recovery.
//! Segments are read and checksummed only when a read decodes them; a segment
//! that does not decode is fetched once more and then skipped as a hole of its
//! region or fails the read, as `on_corrupted_segment` says.
//!
//! Entry ids are object-sequence-major, see [`entry_id`]: the high bits of an
//! id name the object that holds the entry, the low bits its position among
//! the entries of its region in that object.
//!
//! Remote recovery uses [`ObjectStoreWalReaders`] to share a read-only reader
//! per source prefix. Listing an upper bound reads no object indexes; preparing
//! a range refreshes the listing and reuses cached indexes. Known last-entry
//! bounds anchor their own chains, while listed bounds use the complete-chain
//! selection of startup recovery, requiring the maximum listed epoch.
//! Neither path opens a writable store or modifies the source. The caller owns
//! the lifetime of pending recovery ranges and
//! publishes progress only after a successful read.

mod batch;
mod catalog;
mod early_seal;
mod format;
mod history;
mod index;
mod io;
mod prefetch;
mod reader;
mod store;

pub use batch::entry_id;
pub use reader::{NodeWalPrefix, ObjectStoreWalReader, ObjectStoreWalReaders, WalReadUpperBound};
pub use store::{ObjectStoreLogStore, UnreleasedRegions, WalHole};
