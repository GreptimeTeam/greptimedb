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

//! Specialized JSON path presence index.
//!
//! This module owns the physical format of the JSON path index: one
//! self-contained blob per indexed column per SST. It records which paths are
//! present in each segment of rows, nothing else — no values, types or counts.
//!
//! [`Builder`] accumulates the paths of a row group while rows are written and
//! emits the blob; [`Directory`] reads the whole blob back and answers presence
//! queries with absolute candidate row ranges. At granularity one the ranges are
//! exact; at larger granularities they may contain rows where the path is absent.
//! [`OwnedDirectory`] keeps a validated blob and hands out a borrowing
//! [`Directory`] without copying or revalidating it.
//!
//! # Blob layout
//!
//! ```text
//! +--------+-------------+----------------+------------+----------+
//! | header | field names | field offsets  | node table | postings |
//! +--------+-------------+----------------+------------+----------+
//! ```
//!
//! - `header`: fixed [`HEADER_LEN`] bytes holding the magic, the format
//!   version, the identity of the index (column id, row count, granularity), the
//!   geometry of the remaining sections and their checksums.
//! - `field names`: the field dictionary of the column: the UTF-8 field names
//!   concatenated, sorted and unique.
//! - `field offsets`: fixed-width offsets into `field names` with one extra
//!   entry for the end offset, so a name is located by binary search.
//! - `node table`: the trie in breadth-first order, one fixed-width record per
//!   node: the incoming edge (kind plus dictionary key), the child range and the
//!   posting. Node 0 is the implicit root and carries no edge.
//! - `postings`: the posting bodies of the dense encodings. Every body is
//!   prefixed with its own checksum and bodies with identical content are stored
//!   once. The `POSTING_ALL` and `POSTING_SINGLE` encodings carry no body: their
//!   segments are inlined in the node record, so they need no body of their own.
//!
//! If the posting section is damaged, the validated directory can still answer
//! paths that do not need a body. An inlined nested posting may nevertheless
//! require a dense parent's body to verify consistency along the path.
//!
//! # Path semantics
//!
//! A path is a sequence of [`Edge`]s. Object members contribute
//! [`Edge::Field`]; every array element contributes one [`Edge::ArrayElement`],
//! so element indices are never encoded. The empty path is not indexed:
//! `lookup(&[])` reports "unknown", which callers must treat as "cannot prune".

mod build;
mod encode;
mod format;
mod read;

#[cfg(test)]
mod tests;

pub use build::{AbandonReason, Builder};
pub use format::FORMAT_VERSION;
pub use read::{Directory, OwnedDirectory};

/// One edge of a JSON path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Edge<'a> {
    /// An object member addressed by its field name.
    Field(&'a str),
    /// Any element of an array, written `[*]` in JSON path syntax.
    ArrayElement,
}

/// Prefix of every blob name; the format version and the column id follow it.
pub const BLOB_NAME_PREFIX: &str = "greptime-json-path-index-v";

/// Name of the Puffin blob holding the JSON path index of a column.
///
/// The name carries the column id and the format version so that readers can
/// skip blobs they do not understand and different columns never collide.
pub fn blob_name(column_id: u32) -> String {
    format!("{BLOB_NAME_PREFIX}{FORMAT_VERSION}-{column_id}")
}

/// Splits a name produced by [`blob_name`] into the format version it declares
/// and the column it indexes.
pub fn parse_blob_name(name: &str) -> Option<(u8, u32)> {
    let (version, column_id) = name.strip_prefix(BLOB_NAME_PREFIX)?.split_once('-')?;
    Some((version.parse().ok()?, column_id.parse().ok()?))
}

/// Length in bytes of the fixed-size header that starts a JSON path index blob.
pub const HEADER_LEN: usize = format::HEADER_LEN;

/// What a JSON path index blob declares about itself in its header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobHeader {
    /// Version of the blob layout.
    pub format_version: u8,
    /// Column the blob indexes.
    pub column_id: u32,
    /// Rows covered by one segment.
    pub granularity: u32,
    /// Rows the blob covers.
    pub total_rows: u64,
    /// Segments the blob covers.
    pub segment_count: u32,
}

/// Parses the header from the leading [`HEADER_LEN`] bytes of a JSON path index blob.
///
/// This reads only the header, so a caller learns what the blob claims to
/// describe without downloading its sections. A header whose segment count does
/// not cover its row count is rejected.
pub fn parse_blob_header(header: &[u8]) -> Option<BlobHeader> {
    let header = format::parse_header(header)?;
    if header.segment_count != format::segment_count(header.total_rows, header.granularity)? {
        return None;
    }
    Some(BlobHeader {
        format_version: FORMAT_VERSION,
        column_id: header.column_id,
        granularity: header.granularity,
        total_rows: header.total_rows,
        segment_count: header.segment_count,
    })
}
