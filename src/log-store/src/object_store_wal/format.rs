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

//! Encoding and decoding of a single WAL object. The byte layout is described
//! in the [module documentation](super).

use std::collections::BTreeMap;
use std::ops::Range;

use bytes::{BufMut, Bytes, BytesMut};
use snafu::{OptionExt, ensure};
use store_api::storage::RegionId;

use crate::error::{CorruptedWalObjectSnafu, Result};

const HEADER_MAGIC: &[u8; 8] = b"GTWALOBJ";
const TRAILER_MAGIC: &[u8; 8] = b"GTWALTRL";
/// Predecessor sequence recorded for an object that starts a chain. Object
/// sequences stay below `OBJECT_SEQ_LIMIT`, so it never names an object.
const NO_PREDECESSOR: u64 = u64::MAX;

/// Length of the object header: magic, version, object sequence, epoch,
/// predecessor sequence, predecessor epoch, reclaim boundary and the CRC32 of
/// the header.
pub(crate) const HEADER_LEN: usize = 8 + 2 + 8 + 8 + 8 + 8 + 8 + 4;
/// Length of the fixed trailer: footer offset, footer length, footer CRC32,
/// object CRC32 and magic.
pub(crate) const TRAILER_LEN: usize = 8 + 8 + 4 + 4 + 8;
const SEGMENT_HEADER_LEN: usize = 8 + 4;
/// Length of a record without its payload: entry id and payload length.
const RECORD_HEADER_LEN: usize = 8 + 4;
/// Longest payload of a record, whose length is stored as a `u32`.
pub(crate) const MAX_PAYLOAD_LEN: usize = u32::MAX as usize;
/// Length of one footer entry in version 1: region id, entry id range, entry
/// count, segment offset, segment length and segment CRC32. In version 2 the
/// length and the CRC32 of the raw segment follow.
pub(crate) const FOOTER_ENTRY_LEN: usize = 8 + 8 + 8 + 4 + 8 + 8 + 4;
/// Length of those two fields.
const RAW_FIELDS_LEN: usize = 8 + 4;
/// Length of the entry count the footer starts with.
const FOOTER_COUNT_LEN: usize = 4;
/// Smallest raw segment that is compressed. Each call of the compressor clears
/// a hash table of 8 KiB or more and allocates an output buffer, and the bytes
/// of a smaller segment are often mostly framing. Only the writer applies this
/// bound.
const MIN_COMPRESSED_SEGMENT_LEN: usize = 8 * 1024;
/// Largest raw segment that is compressed. It bounds the buffer a segment is
/// decompressed into, whatever length its footer entry declares.
const MAX_COMPRESSED_SEGMENT_LEN: usize = 16 * 1024 * 1024;

/// Format version of a WAL object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FormatVersion {
    /// Every segment is stored raw.
    V1 = 1,
    /// A segment may be stored as the LZ4 block of its raw bytes, and every
    /// footer entry also describes the raw segment.
    V2 = 2,
}

impl FormatVersion {
    fn footer_entry_len(self) -> usize {
        match self {
            FormatVersion::V1 => FOOTER_ENTRY_LEN,
            FormatVersion::V2 => FOOTER_ENTRY_LEN + RAW_FIELDS_LEN,
        }
    }
}

/// Header of a WAL object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Header {
    pub(crate) version: FormatVersion,
    pub(crate) object_seq: u64,
    /// Epoch of the store instance that wrote the object: one above the
    /// sequence of the start object the instance created, so the epoch also
    /// identifies the instance.
    pub(crate) epoch: u64,
    /// The object this object extends, `None` for the first object of a chain.
    pub(crate) prev: Option<ChainLink>,
    /// Every object below this sequence was fully flushed when this object
    /// was sealed, so the chain recovery replays need not reach below it. It
    /// is at or below the sequence of the object.
    pub(crate) reclaim_boundary: u64,
}

/// Names the object another object extends: its sequence and the epoch
/// recorded in its header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChainLink {
    pub(crate) object_seq: u64,
    pub(crate) epoch: u64,
}

/// A single WAL entry inside an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) region_id: RegionId,
    pub(crate) entry_id: u64,
    pub(crate) payload: Bytes,
}

/// The region whose segment holds the release records of an object, as a
/// single entry whose payload [`encode_releases`] writes. It is an ordinary
/// segment, so a reader that predates release records reads the object as
/// any other; no region is ever assigned this id.
pub(crate) const RELEASE_REGION_ID: RegionId = RegionId::from_u64(u64::MAX);

/// A release record: no entry of the region with an id at or below
/// `entry_id` is needed any more, `u64::MAX` releasing the region in full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Release {
    pub(crate) region_id: RegionId,
    pub(crate) entry_id: u64,
}

/// Footer entry describing the segment of one region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FooterEntry {
    pub(crate) region_id: RegionId,
    pub(crate) min_entry_id: u64,
    pub(crate) max_entry_id: u64,
    pub(crate) entry_count: u32,
    pub(crate) segment_offset: u64,
    /// Length of the segment as stored.
    pub(crate) segment_len: u64,
    /// CRC32 of the segment as stored.
    pub(crate) segment_crc32: u32,
    /// The segment before compression. `None` in an object of version 1 and
    /// `Some` in every entry of version 2, also for a segment that is stored
    /// without compression: [`RawSegment`] says how to tell the two apart.
    pub(crate) raw: Option<RawSegment>,
}

/// Describes the raw bytes of a segment of version 2, which every footer entry
/// of that version has. The segment is compressed when `len` is larger than
/// the `segment_len` of the entry, and stored as it is when they are equal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawSegment {
    pub(crate) len: u64,
    pub(crate) crc32: u32,
}

impl FooterEntry {
    /// Bytes that compression took off the segment.
    pub(crate) fn saved_len(&self) -> u64 {
        self.raw
            .map_or(0, |raw| raw.len.saturating_sub(self.segment_len))
    }
}

/// Fixed-size trailer locating the footer of an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FixedTrailer {
    pub(crate) footer_offset: u64,
    pub(crate) footer_len: u64,
    pub(crate) footer_crc32: u32,
    pub(crate) object_crc32: u32,
}

/// An encoded object together with the metadata a writer indexes it by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EncodedObject {
    pub(crate) bytes: Bytes,
    pub(crate) footer: Vec<FooterEntry>,
    pub(crate) trailer: FixedTrailer,
}

/// A decoded object with its records ordered by region id and entry id.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedObject {
    pub(crate) header: Header,
    pub(crate) records: Vec<Record>,
    pub(crate) footer: Vec<FooterEntry>,
}

/// Encodes `records` into one object. Records are grouped into a segment per
/// region; entry ids within a region must be unique. An object without records
/// only extends the chain.
///
/// The header selects the format version. In version 2 a segment of
/// [`MIN_COMPRESSED_SEGMENT_LEN`] to [`MAX_COMPRESSED_SEGMENT_LEN`] is
/// compressed if that leaves at most 85% of its length.
pub(crate) fn encode_object(header: Header, records: &[Record]) -> Result<EncodedObject> {
    let mut grouped = BTreeMap::<RegionId, Vec<&Record>>::new();
    for record in records {
        grouped.entry(record.region_id).or_default().push(record);
    }
    for (region_id, records) in &mut grouped {
        records.sort_unstable_by_key(|record| record.entry_id);
        ensure!(
            !records
                .windows(2)
                .any(|pair| pair[0].entry_id >= pair[1].entry_id),
            CorruptedWalObjectSnafu {
                reason: format!("non-monotonic entry id for region {region_id}"),
            }
        );
    }

    let mut output = BytesMut::new();
    encode_header(&header, &mut output);

    let mut directory = Vec::with_capacity(grouped.len());
    for (region_id, records) in grouped {
        let segment_offset = to_u64(output.len(), "segment offset")?;
        let entry_count = to_u32(records.len(), "segment entry count")?;
        let segment_start = output.len();

        output.put_u64(region_id.as_u64());
        output.put_u32(entry_count);
        for record in &records {
            output.put_u64(record.entry_id);
            output.put_u32(to_u32(record.payload.len(), "record payload")?);
            output.put_slice(&record.payload);
        }

        let mut segment_crc32 = crc32fast::hash(&output[segment_start..]);
        let raw = match header.version {
            FormatVersion::V1 => None,
            FormatVersion::V2 => {
                let raw = RawSegment {
                    len: to_u64(output.len() - segment_start, "raw segment length")?,
                    crc32: segment_crc32,
                };
                if compress_segment(&mut output, segment_start) {
                    segment_crc32 = crc32fast::hash(&output[segment_start..]);
                }
                Some(raw)
            }
        };
        directory.push(FooterEntry {
            region_id,
            min_entry_id: records[0].entry_id,
            max_entry_id: records[records.len() - 1].entry_id,
            entry_count,
            segment_offset,
            segment_len: to_u64(output.len() - segment_start, "segment length")?,
            segment_crc32,
            raw,
        });
    }

    let footer_offset = to_u64(output.len(), "footer offset")?;
    let footer_start = output.len();
    encode_footer(&directory, &mut output)?;
    let footer = &output[footer_start..];
    let trailer = FixedTrailer {
        footer_offset,
        footer_len: to_u64(footer.len(), "footer length")?,
        footer_crc32: crc32fast::hash(footer),
        object_crc32: 0,
    };
    let trailer = FixedTrailer {
        object_crc32: object_crc32(&output, trailer),
        ..trailer
    };
    encode_trailer(trailer, &mut output);

    // The buffer grew to hold raw segments. The object waits in memory for its
    // upload, so it does not keep a buffer that compression left mostly empty.
    let bytes = if output.capacity() / 2 > output.len() {
        Bytes::copy_from_slice(&output)
    } else {
        output.freeze()
    };
    Ok(EncodedObject {
        bytes,
        footer: directory,
        trailer,
    })
}

/// Replaces the raw segment, the slice from `start` to the end of `output`,
/// with its LZ4 block, unless the length of the segment is out of bounds or
/// the block is longer than 85% of it. Only the block length is compared, as
/// the footer entry has the same length either way. Returns whether it did.
fn compress_segment(output: &mut BytesMut, start: usize) -> bool {
    let segment = &output[start..];
    if !(MIN_COMPRESSED_SEGMENT_LEN..=MAX_COMPRESSED_SEGMENT_LEN).contains(&segment.len()) {
        return false;
    }
    let block = lz4_flex::block::compress(segment);
    if block.len() > segment.len() * 85 / 100 {
        return false;
    }
    output.truncate(start);
    output.put_slice(&block);
    true
}

/// Returns the length of the object whose footer is `footer`, derived from the
/// layout: the segments tile the body after the header, and the footer, which
/// holds an entry count and one entry per segment, and the trailer follow them.
pub(crate) fn object_len(footer: &[FooterEntry]) -> u64 {
    let segments = footer.iter().map(|entry| entry.segment_len).sum::<u64>();
    let version = match footer.first() {
        Some(entry) if entry.raw.is_some() => FormatVersion::V2,
        _ => FormatVersion::V1,
    };
    let framing =
        HEADER_LEN + FOOTER_COUNT_LEN + footer.len() * version.footer_entry_len() + TRAILER_LEN;
    segments + framing as u64
}

/// Decodes and verifies the header from the first [`HEADER_LEN`] bytes of an
/// object.
pub(crate) fn decode_header(bytes: &[u8]) -> Result<Header> {
    ensure!(
        bytes.len() >= HEADER_LEN,
        CorruptedWalObjectSnafu {
            reason: truncated("header", bytes.len(), HEADER_LEN),
        }
    );

    let mut reader = Reader::new(&bytes[..HEADER_LEN]);
    let magic = reader.take(HEADER_MAGIC.len(), "header")?;
    ensure!(
        magic == HEADER_MAGIC,
        CorruptedWalObjectSnafu {
            reason: invalid_magic("header", HEADER_MAGIC, magic),
        }
    );
    let version = match reader.u16("header")? {
        1 => FormatVersion::V1,
        2 => FormatVersion::V2,
        version => {
            return CorruptedWalObjectSnafu {
                reason: format!("unsupported format version {version}, expected version 1 or 2"),
            }
            .fail();
        }
    };
    let object_seq = reader.u64("header")?;
    let epoch = reader.u64("header")?;
    let prev_object_seq = reader.u64("header")?;
    let prev_epoch = reader.u64("header")?;
    let reclaim_boundary = reader.u64("header")?;
    let header_crc32 = reader.u32("header")?;
    let checksum = crc32fast::hash(&bytes[..HEADER_LEN - 4]);
    ensure!(
        checksum == header_crc32,
        CorruptedWalObjectSnafu {
            reason: checksum_mismatch("header", header_crc32, checksum),
        }
    );
    ensure!(
        reclaim_boundary <= object_seq,
        CorruptedWalObjectSnafu {
            reason: format!(
                "reclaim boundary {reclaim_boundary} is above the object sequence {object_seq}"
            ),
        }
    );
    let prev = (prev_object_seq != NO_PREDECESSOR).then_some(ChainLink {
        object_seq: prev_object_seq,
        epoch: prev_epoch,
    });
    Ok(Header {
        version,
        object_seq,
        epoch,
        prev,
        reclaim_boundary,
    })
}

/// Decodes the trailer from the last [`TRAILER_LEN`] bytes of an object.
pub(crate) fn decode_trailer(bytes: &[u8]) -> Result<FixedTrailer> {
    ensure!(
        bytes.len() >= TRAILER_LEN,
        CorruptedWalObjectSnafu {
            reason: truncated("trailer", bytes.len(), TRAILER_LEN),
        }
    );
    ensure!(
        bytes.len() <= TRAILER_LEN,
        CorruptedWalObjectSnafu {
            reason: trailing_bytes("trailer", bytes.len(), TRAILER_LEN),
        }
    );

    let mut reader = Reader::new(bytes);
    let trailer = FixedTrailer {
        footer_offset: reader.u64("trailer")?,
        footer_len: reader.u64("trailer")?,
        footer_crc32: reader.u32("trailer")?,
        object_crc32: reader.u32("trailer")?,
    };
    let magic = reader.take(TRAILER_MAGIC.len(), "trailer")?;
    ensure!(
        magic == TRAILER_MAGIC,
        CorruptedWalObjectSnafu {
            reason: invalid_magic("trailer", TRAILER_MAGIC, magic),
        }
    );
    Ok(trailer)
}

/// Decodes the footer that `trailer` points at in an object of `version`.
pub(crate) fn decode_footer(
    bytes: &[u8],
    trailer: FixedTrailer,
    version: FormatVersion,
) -> Result<Vec<FooterEntry>> {
    let footer_len = to_usize(trailer.footer_len, "footer length")?;
    ensure!(
        bytes.len() >= footer_len,
        CorruptedWalObjectSnafu {
            reason: truncated("footer", bytes.len(), footer_len),
        }
    );
    ensure!(
        bytes.len() <= footer_len,
        CorruptedWalObjectSnafu {
            reason: trailing_bytes("footer", bytes.len(), footer_len),
        }
    );
    let checksum = crc32fast::hash(bytes);
    ensure!(
        checksum == trailer.footer_crc32,
        CorruptedWalObjectSnafu {
            reason: checksum_mismatch("footer", trailer.footer_crc32, checksum),
        }
    );

    let mut reader = Reader::new(bytes);
    let count = reader.u32("footer")? as usize;
    let expected_len = count
        .checked_mul(version.footer_entry_len())
        .and_then(|len| len.checked_add(4))
        .with_context(|| CorruptedWalObjectSnafu {
            reason: format!("footer declares {count} entries, which overflows its length"),
        })?;
    ensure!(
        expected_len == bytes.len(),
        CorruptedWalObjectSnafu {
            reason: format!(
                "footer declares {count} entries, expected length {expected_len}, actual {}",
                bytes.len()
            ),
        }
    );

    let mut directory = Vec::with_capacity(count);
    let mut previous_region = None;
    for _ in 0..count {
        let region_id = RegionId::from_u64(reader.u64("footer")?);
        if let Some(previous) = previous_region {
            ensure!(
                previous < region_id,
                CorruptedWalObjectSnafu {
                    reason: if previous == region_id {
                        format!("duplicate footer entry for region {region_id}")
                    } else {
                        format!(
                            "footer entries are not ordered by region, {previous} precedes {region_id}"
                        )
                    },
                }
            );
        }
        previous_region = Some(region_id);

        let entry = FooterEntry {
            region_id,
            min_entry_id: reader.u64("footer")?,
            max_entry_id: reader.u64("footer")?,
            entry_count: reader.u32("footer")?,
            segment_offset: reader.u64("footer")?,
            segment_len: reader.u64("footer")?,
            segment_crc32: reader.u32("footer")?,
            raw: match version {
                FormatVersion::V1 => None,
                FormatVersion::V2 => Some(RawSegment {
                    len: reader.u64("footer")?,
                    crc32: reader.u32("footer")?,
                }),
            },
        };
        let raw_len = entry.raw.map_or(entry.segment_len, |raw| raw.len);
        let is_valid_len = if raw_len == entry.segment_len {
            raw_len >= SEGMENT_HEADER_LEN as u64
        } else {
            let min_raw_len =
                SEGMENT_HEADER_LEN as u64 + u64::from(entry.entry_count) * RECORD_HEADER_LEN as u64;
            entry.segment_len > 0
                && raw_len > entry.segment_len
                && (min_raw_len..=MAX_COMPRESSED_SEGMENT_LEN as u64).contains(&raw_len)
        };
        ensure!(
            entry.entry_count > 0 && entry.min_entry_id <= entry.max_entry_id && is_valid_len,
            CorruptedWalObjectSnafu {
                reason: format!(
                    "invalid footer entry for region {}, entry ids {}..={}, {} entries, segment length {}, raw length {raw_len}",
                    entry.region_id,
                    entry.min_entry_id,
                    entry.max_entry_id,
                    entry.entry_count,
                    entry.segment_len
                ),
            }
        );
        directory.push(entry);
    }
    Ok(directory)
}

/// Decodes the segment that `entry` describes. The checksum of the stored bytes
/// is verified before a compressed segment is decompressed, and in version 2
/// that of the raw bytes before they are parsed.
pub(crate) fn decode_segment(bytes: &[u8], entry: &FooterEntry) -> Result<Vec<Record>> {
    let segment_len = to_usize(entry.segment_len, "segment length")?;
    ensure!(
        bytes.len() >= segment_len,
        CorruptedWalObjectSnafu {
            reason: truncated("segment", bytes.len(), segment_len),
        }
    );
    ensure!(
        bytes.len() <= segment_len,
        CorruptedWalObjectSnafu {
            reason: trailing_bytes("segment", bytes.len(), segment_len),
        }
    );
    let checksum = crc32fast::hash(bytes);
    ensure!(
        checksum == entry.segment_crc32,
        CorruptedWalObjectSnafu {
            reason: checksum_mismatch(
                &format!("segment of region {}", entry.region_id),
                entry.segment_crc32,
                checksum
            ),
        }
    );

    let decompressed;
    let (bytes, checksum) = match entry.raw {
        Some(raw) if raw.len > entry.segment_len => {
            decompressed = decompress_segment(bytes, entry.region_id, raw.len)?;
            (decompressed.as_slice(), crc32fast::hash(&decompressed))
        }
        _ => (bytes, checksum),
    };
    if let Some(raw) = entry.raw {
        ensure!(
            checksum == raw.crc32,
            CorruptedWalObjectSnafu {
                reason: checksum_mismatch(
                    &format!("raw segment of region {}", entry.region_id),
                    raw.crc32,
                    checksum
                ),
            }
        );
    }
    let mut reader = Reader::new(bytes);
    let region_id = RegionId::from_u64(reader.u64("segment")?);
    let count = reader.u32("segment")?;
    ensure!(
        region_id == entry.region_id && count == entry.entry_count,
        CorruptedWalObjectSnafu {
            reason: format!(
                "segment holds region {region_id} with {count} entries, footer expects region {} with {} entries",
                entry.region_id, entry.entry_count
            ),
        }
    );
    // Every record needs at least an entry id and a payload length. Bound the
    // allocation by bytes that are actually present before trusting `count`.
    let max_count = reader.remaining_len() / RECORD_HEADER_LEN;
    ensure!(
        count as usize <= max_count,
        CorruptedWalObjectSnafu {
            reason: format!(
                "segment declares {count} entries but only holds bytes for {max_count}"
            ),
        }
    );

    let mut records = Vec::with_capacity(count as usize);
    let mut previous_id = None;
    for _ in 0..count {
        let entry_id = reader.u64("segment")?;
        ensure!(
            previous_id.is_none_or(|previous| previous < entry_id),
            CorruptedWalObjectSnafu {
                reason: format!("non-monotonic entry id for region {region_id}"),
            }
        );
        previous_id = Some(entry_id);
        let payload_len = reader.u32("segment")? as usize;
        let payload = Bytes::copy_from_slice(reader.take(payload_len, "segment")?);
        records.push(Record {
            region_id,
            entry_id,
            payload,
        });
    }
    ensure!(
        reader.is_empty(),
        CorruptedWalObjectSnafu {
            reason: trailing_bytes("segment", bytes.len(), bytes.len() - reader.remaining_len()),
        }
    );
    ensure!(
        records.first().map(|record| record.entry_id) == Some(entry.min_entry_id)
            && records.last().map(|record| record.entry_id) == Some(entry.max_entry_id),
        CorruptedWalObjectSnafu {
            reason: format!(
                "segment of region {region_id} holds entry ids {:?}..={:?}, footer expects {}..={}",
                records.first().map(|record| record.entry_id),
                records.last().map(|record| record.entry_id),
                entry.min_entry_id,
                entry.max_entry_id
            ),
        }
    );
    Ok(records)
}

/// Decompresses the LZ4 block of the segment of `region_id`, whose raw length
/// [`decode_footer`] checked against [`MAX_COMPRESSED_SEGMENT_LEN`].
fn decompress_segment(block: &[u8], region_id: RegionId, raw_len: u64) -> Result<Vec<u8>> {
    let raw_len = to_usize(raw_len, "raw segment length")?;
    lz4_flex::block::decompress(block, raw_len)
        .ok()
        .filter(|raw| raw.len() == raw_len)
        .with_context(|| CorruptedWalObjectSnafu {
            reason: format!(
                "compressed segment of region {region_id} does not decode to {raw_len} bytes"
            ),
        })
}

/// Encodes release records, ordered by region and at most one per region, as
/// the payload of the entry of [`RELEASE_REGION_ID`]: their count, then the
/// region id and the entry id of each.
pub(crate) fn encode_releases(releases: &BTreeMap<RegionId, u64>) -> Bytes {
    let mut output = BytesMut::with_capacity(4 + releases.len() * 16);
    output.put_u32(releases.len() as u32);
    for (region_id, entry_id) in releases {
        output.put_u64(region_id.as_u64());
        output.put_u64(*entry_id);
    }
    output.freeze()
}

/// Decodes the payload [`encode_releases`] writes.
pub(crate) fn decode_releases(payload: &[u8]) -> Result<Vec<Release>> {
    let mut reader = Reader::new(payload);
    let count = reader.u32("release records")? as usize;
    ensure!(
        count > 0 && reader.remaining_len() == count * 16,
        CorruptedWalObjectSnafu {
            reason: format!(
                "release records declare {count} records in {} bytes",
                reader.remaining_len()
            ),
        }
    );
    let mut releases = Vec::<Release>::with_capacity(count);
    for _ in 0..count {
        let region_id = RegionId::from_u64(reader.u64("release records")?);
        ensure!(
            releases
                .last()
                .is_none_or(|last| last.region_id < region_id),
            CorruptedWalObjectSnafu {
                reason: format!("release records are not strictly ordered at region {region_id}"),
            }
        );
        releases.push(Release {
            region_id,
            entry_id: reader.u64("release records")?,
        });
    }
    Ok(releases)
}

/// Lower bound on the length of an object: header, a footer holding only its
/// entry count and the trailer.
pub(crate) const MIN_OBJECT_LEN: usize = HEADER_LEN + 4 + TRAILER_LEN;

/// Locates the footer inside an object of `object_len` bytes from its trailer.
/// The footer must follow the header and end where the trailer starts.
pub(crate) fn footer_range(trailer: FixedTrailer, object_len: usize) -> Result<Range<usize>> {
    ensure!(
        object_len >= MIN_OBJECT_LEN,
        CorruptedWalObjectSnafu {
            reason: truncated("object", object_len, MIN_OBJECT_LEN),
        }
    );
    let trailer_start = object_len - TRAILER_LEN;
    let footer_start = to_usize(trailer.footer_offset, "footer offset")?;
    let footer_len = to_usize(trailer.footer_len, "footer length")?;
    let footer_end =
        footer_start
            .checked_add(footer_len)
            .with_context(|| CorruptedWalObjectSnafu {
                reason: format!("footer range {footer_start}..{footer_len} overflows the object"),
            })?;
    ensure!(
        footer_start >= HEADER_LEN && footer_end == trailer_start,
        CorruptedWalObjectSnafu {
            reason: format!(
                "invalid footer range {footer_start}..{footer_end}, expected {HEADER_LEN}..{trailer_start}"
            ),
        }
    );
    Ok(footer_start..footer_end)
}

/// Checks that the segments `footer` describes tile the object body: the first
/// starts right after the header, each follows the previous one without a gap
/// or overlap, and the last ends where the footer at `footer_start` begins.
pub(crate) fn verify_segment_ranges(footer: &[FooterEntry], footer_start: usize) -> Result<()> {
    let mut expected_offset = HEADER_LEN;
    for entry in footer {
        let start = to_usize(entry.segment_offset, "segment offset")?;
        let len = to_usize(entry.segment_len, "segment length")?;
        let end = start
            .checked_add(len)
            .with_context(|| CorruptedWalObjectSnafu {
                reason: format!(
                    "segment range {start}..{len} of region {} overflows the object",
                    entry.region_id
                ),
            })?;
        ensure!(
            start == expected_offset && end <= footer_start,
            CorruptedWalObjectSnafu {
                reason: format!(
                    "invalid segment range {start}..{end} of region {}, expected {expected_offset}..{footer_start}",
                    entry.region_id
                ),
            }
        );
        expected_offset = end;
    }
    ensure!(
        expected_offset == footer_start,
        CorruptedWalObjectSnafu {
            reason: format!(
                "invalid segment range, segments end at {expected_offset}, footer starts at {footer_start}"
            ),
        }
    );
    Ok(())
}

/// Decodes a whole object, verifying every checksum and byte range. Recovery
/// reads only the header, trailer and footer, so this is the reference
/// decoder that tests check the store against.
#[cfg(test)]
pub(crate) fn decode_object(bytes: &[u8]) -> Result<DecodedObject> {
    ensure!(
        bytes.len() >= MIN_OBJECT_LEN,
        CorruptedWalObjectSnafu {
            reason: truncated("object", bytes.len(), MIN_OBJECT_LEN),
        }
    );

    let header = decode_header(bytes)?;
    let trailer_start = bytes.len() - TRAILER_LEN;
    let trailer = decode_trailer(&bytes[trailer_start..])?;
    let footer_range = footer_range(trailer, bytes.len())?;
    let footer_start = footer_range.start;

    let footer = decode_footer(&bytes[footer_range], trailer, header.version)?;
    verify_segment_ranges(&footer, footer_start)?;

    let mut records = Vec::new();
    for entry in &footer {
        let start = entry.segment_offset as usize;
        let end = start + entry.segment_len as usize;
        records.extend(decode_segment(&bytes[start..end], entry)?);
    }
    let checksum = object_crc32(&bytes[..trailer_start], trailer);
    ensure!(
        checksum == trailer.object_crc32,
        CorruptedWalObjectSnafu {
            reason: checksum_mismatch("object", trailer.object_crc32, checksum),
        }
    );

    Ok(DecodedObject {
        header,
        records,
        footer,
    })
}

/// Makes every checksum of stored bytes after the header match `bytes`, whose
/// layout is valid. The checksums of raw segments stay as they are.
#[cfg(test)]
pub(crate) fn refresh_stored_checksums(bytes: &mut [u8]) {
    let version = decode_header(bytes).unwrap().version;
    let trailer_start = bytes.len() - TRAILER_LEN;
    let trailer = decode_trailer(&bytes[trailer_start..]).unwrap();
    let footer = trailer.footer_offset as usize..trailer_start;
    for entry in footer.clone().skip(4).step_by(version.footer_entry_len()) {
        let field = |at: usize| {
            let field = bytes[entry + at..][..8].try_into().unwrap();
            u64::from_be_bytes(field) as usize
        };
        let (start, len) = (field(28), field(36));
        let checksum = crc32fast::hash(&bytes[start..start + len]);
        bytes[entry + 44..][..4].copy_from_slice(&checksum.to_be_bytes());
    }
    let trailer = FixedTrailer {
        footer_crc32: crc32fast::hash(&bytes[footer]),
        ..trailer
    };
    let trailer = FixedTrailer {
        object_crc32: object_crc32(&bytes[..trailer_start], trailer),
        ..trailer
    };
    let mut output = BytesMut::new();
    encode_trailer(trailer, &mut output);
    bytes[trailer_start..].copy_from_slice(&output);
}

fn encode_header(header: &Header, output: &mut BytesMut) {
    let start = output.len();
    output.put_slice(HEADER_MAGIC);
    output.put_u16(header.version as u16);
    output.put_u64(header.object_seq);
    output.put_u64(header.epoch);
    let prev = header.prev.unwrap_or(ChainLink {
        object_seq: NO_PREDECESSOR,
        epoch: 0,
    });
    output.put_u64(prev.object_seq);
    output.put_u64(prev.epoch);
    output.put_u64(header.reclaim_boundary);
    output.put_u32(crc32fast::hash(&output[start..]));
}

fn encode_footer(directory: &[FooterEntry], output: &mut BytesMut) -> Result<()> {
    output.put_u32(to_u32(directory.len(), "footer entry count")?);
    for entry in directory {
        output.put_u64(entry.region_id.as_u64());
        output.put_u64(entry.min_entry_id);
        output.put_u64(entry.max_entry_id);
        output.put_u32(entry.entry_count);
        output.put_u64(entry.segment_offset);
        output.put_u64(entry.segment_len);
        output.put_u32(entry.segment_crc32);
        if let Some(raw) = entry.raw {
            output.put_u64(raw.len);
            output.put_u32(raw.crc32);
        }
    }
    Ok(())
}

fn encode_trailer(trailer: FixedTrailer, output: &mut BytesMut) {
    output.put_u64(trailer.footer_offset);
    output.put_u64(trailer.footer_len);
    output.put_u32(trailer.footer_crc32);
    output.put_u32(trailer.object_crc32);
    output.put_slice(TRAILER_MAGIC);
}

/// Checksum of everything but the object checksum itself, so the trailer can
/// carry it.
fn object_crc32(bytes_before_trailer: &[u8], trailer: FixedTrailer) -> u32 {
    let mut checksum = crc32fast::Hasher::new();
    checksum.update(bytes_before_trailer);
    checksum.update(&trailer.footer_offset.to_be_bytes());
    checksum.update(&trailer.footer_len.to_be_bytes());
    checksum.update(&trailer.footer_crc32.to_be_bytes());
    checksum.update(TRAILER_MAGIC);
    checksum.finalize()
}

fn truncated(part: &str, actual: usize, expected: usize) -> String {
    format!("truncated {part}, expected at least {expected} bytes, actual {actual}")
}

fn trailing_bytes(part: &str, actual: usize, expected: usize) -> String {
    format!("trailing bytes in {part}, expected {expected} bytes, actual {actual}")
}

fn invalid_magic(part: &str, expected: &[u8], actual: &[u8]) -> String {
    format!(
        "invalid {part} magic, expected {:?}, actual {:?}",
        String::from_utf8_lossy(expected),
        String::from_utf8_lossy(actual)
    )
}

fn checksum_mismatch(part: &str, expected: u32, actual: u32) -> String {
    format!("{part} checksum mismatch, expected {expected:#010x}, actual {actual:#010x}")
}

fn to_u32(value: usize, name: &str) -> Result<u32> {
    u32::try_from(value)
        .ok()
        .with_context(|| CorruptedWalObjectSnafu {
            reason: format!("{name} {value} does not fit into u32"),
        })
}

fn to_u64(value: usize, name: &str) -> Result<u64> {
    u64::try_from(value)
        .ok()
        .with_context(|| CorruptedWalObjectSnafu {
            reason: format!("{name} {value} does not fit into u64"),
        })
}

fn to_usize(value: u64, name: &str) -> Result<usize> {
    usize::try_from(value)
        .ok()
        .with_context(|| CorruptedWalObjectSnafu {
            reason: format!("{name} {value} does not fit into usize"),
        })
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn take(&mut self, len: usize, part: &'static str) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(len)
            .with_context(|| CorruptedWalObjectSnafu {
                reason: truncated(part, self.bytes.len(), len),
            })?;
        let value = self
            .bytes
            .get(self.offset..end)
            .with_context(|| CorruptedWalObjectSnafu {
                reason: truncated(part, self.bytes.len(), end),
            })?;
        self.offset = end;
        Ok(value)
    }

    fn u16(&mut self, part: &'static str) -> Result<u16> {
        Ok(u16::from_be_bytes(
            self.take(2, part)?.try_into().expect("u16 has two bytes"),
        ))
    }

    fn u32(&mut self, part: &'static str) -> Result<u32> {
        Ok(u32::from_be_bytes(
            self.take(4, part)?.try_into().expect("u32 has four bytes"),
        ))
    }

    fn u64(&mut self, part: &'static str) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8, part)?.try_into().expect("u64 has eight bytes"),
        ))
    }

    fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }

    fn remaining_len(&self) -> usize {
        self.bytes.len() - self.offset
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngCore, SeedableRng};

    use super::*;
    use crate::error::Error;

    fn header() -> Header {
        Header {
            version: FormatVersion::V1,
            object_seq: 42,
            epoch: 5,
            prev: Some(ChainLink {
                object_seq: 40,
                epoch: 4,
            }),
            reclaim_boundary: 37,
        }
    }

    fn records() -> Vec<Record> {
        vec![
            Record {
                region_id: RegionId::new(2, 1),
                entry_id: 7,
                payload: Bytes::from_static(b"region-2"),
            },
            Record {
                region_id: RegionId::new(1, 1),
                entry_id: 2,
                payload: Bytes::from_static(b"second"),
            },
            Record {
                region_id: RegionId::new(1, 1),
                entry_id: 1,
                payload: Bytes::from_static(b"first"),
            },
        ]
    }

    #[test]
    fn test_format_rejects_truncation() {
        let encoded = encode_object(header(), &records()).unwrap();
        assert_corrupted(
            decode_object(&encoded.bytes[..HEADER_LEN - 1]),
            "truncated object",
        );
        assert_corrupted(
            decode_trailer(&encoded.bytes[encoded.bytes.len() - TRAILER_LEN + 1..]),
            "truncated trailer",
        );

        let entry = &encoded.footer[0];
        let start = entry.segment_offset as usize;
        let end = start + entry.segment_len as usize - 1;
        assert_corrupted(
            decode_segment(&encoded.bytes[start..end], entry),
            "truncated segment",
        );
    }

    #[test]
    fn test_format_rejects_header_magic_and_version() {
        let encoded = encode_object(header(), &records()).unwrap();

        let mut bad_magic = encoded.bytes.to_vec();
        bad_magic[0] ^= 1;
        assert_corrupted(decode_object(&bad_magic), "invalid header magic");

        let mut bad_version = encoded.bytes.to_vec();
        bad_version[8..10].copy_from_slice(&3u16.to_be_bytes());
        assert_corrupted(decode_object(&bad_version), "unsupported format version 3");

        // Every field after the version is covered by the header checksum,
        // which recovery verifies without reading the whole object.
        for offset in [10, 18, 26, 34, 42, HEADER_LEN - 1] {
            let mut bad_field = encoded.bytes.to_vec();
            bad_field[offset] ^= 1;
            assert_corrupted(decode_header(&bad_field), "header checksum mismatch");
        }
    }

    #[test]
    fn test_format_round_trips_the_first_object_of_a_chain() {
        let first = Header {
            prev: None,
            ..header()
        };
        let encoded = encode_object(first.clone(), &records()).unwrap();
        assert_eq!(first, decode_object(&encoded.bytes).unwrap().header);
    }

    #[test]
    fn test_format_rejects_a_reclaim_boundary_above_the_object() {
        let above = Header {
            reclaim_boundary: header().object_seq + 1,
            ..header()
        };
        let encoded = encode_object(above, &records()).unwrap();
        assert_corrupted(
            decode_header(&encoded.bytes),
            "reclaim boundary 43 is above the object sequence 42",
        );
    }

    #[test]
    fn test_format_rejects_trailer_magic_and_invalid_footer_range() {
        let encoded = encode_object(header(), &records()).unwrap();

        let mut bad_magic = encoded.bytes.to_vec();
        let last = bad_magic.len() - 1;
        bad_magic[last] ^= 1;
        assert_corrupted(decode_object(&bad_magic), "invalid trailer magic");

        let mut bad_range = encoded.bytes.to_vec();
        let trailer_start = bad_range.len() - TRAILER_LEN;
        bad_range[trailer_start..trailer_start + 8].copy_from_slice(&u64::MAX.to_be_bytes());
        assert_corrupted(decode_object(&bad_range), "footer");
    }

    #[test]
    fn test_format_rejects_segment_and_footer_crc_errors() {
        let encoded = encode_object(header(), &records()).unwrap();

        let mut bad_segment = encoded.bytes.to_vec();
        let segment = &encoded.footer[0];
        bad_segment[segment.segment_offset as usize + SEGMENT_HEADER_LEN] ^= 1;
        assert_corrupted(
            decode_object(&bad_segment),
            &format!("segment of region {} checksum mismatch", segment.region_id),
        );

        let mut bad_footer = encoded.bytes.to_vec();
        bad_footer[encoded.trailer.footer_offset as usize] ^= 1;
        assert_corrupted(decode_object(&bad_footer), "footer checksum mismatch");
    }

    #[test]
    fn test_format_rejects_corrupted_trailer_checksums() {
        let encoded = encode_object(header(), &records()).unwrap();
        let trailer_start = encoded.bytes.len() - TRAILER_LEN;

        // The object checksum the trailer stores, at footer offset, footer length
        // and footer checksum.
        let object_crc32_start = trailer_start + 8 + 8 + 4;
        let mut bad_object_crc32 = encoded.bytes.to_vec();
        bad_object_crc32[object_crc32_start] ^= 1;
        assert_corrupted(decode_object(&bad_object_crc32), "object checksum mismatch");

        let footer_crc32_start = trailer_start + 8 + 8;
        let mut bad_footer_crc32 = encoded.bytes.to_vec();
        bad_footer_crc32[footer_crc32_start] ^= 1;
        assert_corrupted(decode_object(&bad_footer_crc32), "footer checksum mismatch");
    }

    #[test]
    fn test_format_round_trips_an_object_without_records() {
        let encoded = encode_object(header(), &[]).unwrap();
        assert!(encoded.footer.is_empty());
        assert_eq!(
            MIN_OBJECT_LEN,
            encoded.bytes.len(),
            "an empty object is a header, an empty footer and the trailer"
        );
        assert_eq!(encoded.bytes.len() as u64, object_len(&encoded.footer));
        let decoded = decode_object(&encoded.bytes).unwrap();
        assert_eq!(header(), decoded.header);
        assert!(decoded.records.is_empty());
        assert!(decoded.footer.is_empty());
    }

    #[test]
    fn test_format_rejects_duplicate_entry_ids() {
        let region_id = RegionId::new(1, 1);
        let records = vec![
            Record {
                region_id,
                entry_id: 1,
                payload: Bytes::from_static(b"first"),
            },
            Record {
                region_id,
                entry_id: 1,
                payload: Bytes::from_static(b"duplicate"),
            },
        ];
        assert_corrupted(
            encode_object(header(), &records),
            &format!("non-monotonic entry id for region {region_id}"),
        );
    }

    #[test]
    fn test_format_rejects_segment_count_larger_than_available_bytes() {
        let region_id = RegionId::new(1, 1);
        let mut segment = BytesMut::new();
        segment.put_u64(region_id.as_u64());
        segment.put_u32(u32::MAX);
        let entry = FooterEntry {
            region_id,
            min_entry_id: 1,
            max_entry_id: 1,
            entry_count: u32::MAX,
            segment_offset: HEADER_LEN as u64,
            segment_len: segment.len() as u64,
            segment_crc32: crc32fast::hash(&segment),
            raw: None,
        };

        assert_corrupted(
            decode_segment(&segment, &entry),
            "segment declares 4294967295 entries but only holds bytes for 0",
        );
    }

    /// A version 1 object holding entries 1, 2 and 3 of region 1 and entries
    /// 10 and 11 of region 2. The bytes were derived from the layout described in
    /// the module documentation, independently of [`encode_object`], so a change
    /// to field order, endianness or checksum coverage fails this test even when
    /// the encoder and the decoder change together.
    const FIXTURE_V1_HEX: &str = concat!(
        // Header: magic, version 1, object sequence 7, epoch 3, predecessor
        // sequence 6, predecessor epoch 2, reclaim boundary 5, header CRC32.
        "475457414c4f424a",
        "0001",
        "0000000000000007",
        "0000000000000003",
        "0000000000000006",
        "0000000000000002",
        "0000000000000005",
        "118e773f",
        // Segment of region 1 at offset 54: region id, entry count, then
        // (entry id, payload length, payload) per entry.
        "0000000100000001",
        "00000003",
        "0000000000000001",
        "00000001",
        "61",
        "0000000000000002",
        "00000002",
        "6262",
        "0000000000000003",
        "00000003",
        "636363",
        // Segment of region 2 at offset 108.
        "0000000200000001",
        "00000002",
        "000000000000000a",
        "00000001",
        "78",
        "000000000000000b",
        "00000002",
        "7979",
        // Footer at offset 147: entry count, then per segment region id, min and
        // max entry id, entry count, segment offset, length and CRC32.
        "00000002",
        "0000000100000001",
        "0000000000000001",
        "0000000000000003",
        "00000003",
        "0000000000000036",
        "0000000000000036",
        "25ac0486",
        "0000000200000001",
        "000000000000000a",
        "000000000000000b",
        "00000002",
        "000000000000006c",
        "0000000000000027",
        "65dc08ec",
        // Trailer: footer offset, footer length, footer CRC32, object CRC32, magic.
        "0000000000000093",
        "0000000000000064",
        "d80c9f07",
        "65c91839",
        "475457414c54524c",
    );

    fn fixture_bytes() -> Vec<u8> {
        let hex = FIXTURE_V1_HEX.as_bytes();
        hex.chunks(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    fn fixture_records() -> Vec<Record> {
        [
            (RegionId::new(1, 1), 1, &b"a"[..]),
            (RegionId::new(1, 1), 2, b"bb"),
            (RegionId::new(1, 1), 3, b"ccc"),
            (RegionId::new(2, 1), 10, b"x"),
            (RegionId::new(2, 1), 11, b"yy"),
        ]
        .into_iter()
        .map(|(region_id, entry_id, payload)| Record {
            region_id,
            entry_id,
            payload: Bytes::copy_from_slice(payload),
        })
        .collect()
    }

    #[test]
    fn test_format_matches_version_1_fixture() {
        let fixture = fixture_bytes();
        let header = Header {
            version: FormatVersion::V1,
            object_seq: 7,
            epoch: 3,
            prev: Some(ChainLink {
                object_seq: 6,
                epoch: 2,
            }),
            reclaim_boundary: 5,
        };
        let footer = vec![
            FooterEntry {
                region_id: RegionId::new(1, 1),
                min_entry_id: 1,
                max_entry_id: 3,
                entry_count: 3,
                segment_offset: 54,
                segment_len: 54,
                segment_crc32: 0x25ac0486,
                raw: None,
            },
            FooterEntry {
                region_id: RegionId::new(2, 1),
                min_entry_id: 10,
                max_entry_id: 11,
                entry_count: 2,
                segment_offset: 108,
                segment_len: 39,
                segment_crc32: 0x65dc08ec,
                raw: None,
            },
        ];
        assert_eq!(279, fixture.len());

        let decoded = decode_object(&fixture).unwrap();
        assert_eq!(header, decoded.header);
        assert_eq!(footer, decoded.footer);
        assert_eq!(fixture_records(), decoded.records);
        let trailer = FixedTrailer {
            footer_offset: 147,
            footer_len: 100,
            footer_crc32: 0xd80c9f07,
            object_crc32: 0x65c91839,
        };
        assert_eq!(
            trailer,
            decode_trailer(&fixture[fixture.len() - TRAILER_LEN..]).unwrap()
        );

        // The encoding does not depend on the order records are passed in.
        let mut reversed = fixture_records();
        reversed.reverse();
        for records in [fixture_records(), reversed] {
            let encoded = encode_object(header.clone(), &records).unwrap();
            assert_eq!(fixture, encoded.bytes.as_ref());
            assert_eq!(footer, encoded.footer);
            assert_eq!(trailer, encoded.trailer);
            assert_eq!(fixture.len() as u64, object_len(&encoded.footer));
        }
    }

    fn compressed_header() -> Header {
        Header {
            version: FormatVersion::V2,
            ..header()
        }
    }

    fn entry_of(region_number: u32, payload: impl Into<Bytes>) -> Record {
        Record {
            region_id: RegionId::new(1, region_number),
            entry_id: (42 << 20) | 1,
            payload: payload.into(),
        }
    }

    /// An object of version 2 with a compressed and a raw segment, written
    /// without [`encode_object`] and frozen under `tests/compatibility`.
    const LZ4_FIXTURE: &[u8] =
        include_bytes!("../../../../tests/compatibility/wal/object_store/lz4_segment.wal");

    #[test]
    fn test_format_decodes_lz4_segment_fixture() {
        let decoded = decode_object(LZ4_FIXTURE).unwrap();
        assert_eq!(compressed_header(), decoded.header);
        let records = vec![entry_of(1, vec![b'Q'; 1000]), entry_of(2, "two")];
        assert_eq!(records, decoded.records);
        let lengths = decoded
            .footer
            .iter()
            .map(|entry| (entry.segment_len, entry.raw.unwrap().len))
            .collect::<Vec<_>>();
        assert_eq!(vec![(39, 1024), (27, 27)], lengths);
        assert_eq!(LZ4_FIXTURE.len() as u64, object_len(&decoded.footer));

        // The encoder describes the same raw segments.
        let encoded = encode_object(compressed_header(), &records).unwrap();
        for (decoded, encoded) in decoded.footer.iter().zip(&encoded.footer) {
            assert_eq!(decoded.raw, encoded.raw);
        }
    }

    #[test]
    fn test_format_compresses_segments_that_shrink_enough_within_the_bounds() {
        // Only the zeros after the noise compress.
        let noise = |percent: usize| {
            let mut payload = vec![0; 16 * 1024];
            let len = payload.len() * percent / 100;
            StdRng::seed_from_u64(1).fill_bytes(&mut payload[..len]);
            payload
        };
        // With 86% noise the block is smaller than the segment, but not enough.
        assert!(lz4_flex::block::compress(&noise(86)).len() < 16 * 1024 * 87 / 100);
        // The segment header, the entry id and the payload length.
        let framing = SEGMENT_HEADER_LEN + RECORD_HEADER_LEN;
        let min = MIN_COMPRESSED_SEGMENT_LEN - framing;
        let max = MAX_COMPRESSED_SEGMENT_LEN - framing;
        for (payload, compressed) in [
            (vec![7; min - 1], false),
            (vec![7; min], true),
            (noise(84), true),
            (noise(86), false),
            (noise(100), false),
            (vec![7; max], true),
            (vec![7; max + 1], false),
        ] {
            let raw_len = (payload.len() + framing) as u64;
            let record = entry_of(1, payload);
            let encoded =
                encode_object(compressed_header(), std::slice::from_ref(&record)).unwrap();
            let entry = &encoded.footer[0];
            assert_eq!(raw_len, entry.raw.unwrap().len);
            assert_eq!(compressed, entry.segment_len < raw_len);
            assert_eq!(encoded.bytes.len() as u64, object_len(&encoded.footer));
            let decoded = decode_object(&encoded.bytes).unwrap();
            assert_eq!(vec![record.clone()], decoded.records);
            assert_eq!(encoded.footer, decoded.footer);

            // The waiting object does not keep the memory of the raw segment.
            let len = encoded.bytes.len();
            assert!(BytesMut::from(encoded.bytes).capacity() <= 2 * len);

            let version_1 = encode_object(header(), &[record]).unwrap();
            assert_eq!(raw_len, version_1.footer[0].segment_len);
        }
    }

    #[test]
    fn test_format_rejects_a_wrong_raw_length() {
        let records = (1..=1000)
            .map(|entry_id| Record {
                entry_id,
                ..entry_of(1, vec![7; 10])
            })
            .collect::<Vec<_>>();
        let encoded = encode_object(compressed_header(), &records).unwrap();
        let raw_len = 12 + 1000 * (12 + 10);
        assert_eq!(raw_len, encoded.footer[0].raw.unwrap().len);
        // What a thousand records without a payload take.
        let min_len = 12 + 1000 * 12;
        assert!(encoded.footer[0].segment_len < min_len);
        let max_len = MAX_COMPRESSED_SEGMENT_LEN as u64;
        for (len, reason) in [
            // Refused with the footer, before anything is allocated for it.
            (0, "invalid footer entry"),
            (min_len - 1, "invalid footer entry"),
            (max_len + 1, "invalid footer entry"),
            (u64::MAX, "invalid footer entry"),
            (min_len, "does not decode to 12012 bytes"),
            (raw_len - 1, "does not decode to 22011 bytes"),
            (raw_len + 1, "does not decode to 22013 bytes"),
            (max_len, "does not decode to 16777216 bytes"),
        ] {
            let bytes = with_segment(&encoded, |_, raw| raw.len = len);
            assert_corrupted(decode_object(&bytes), reason);
        }

        // Enough for the only record, but below the stored length.
        let encoded = encode_object(compressed_header(), &[entry_of(1, vec![7; 10_000])]).unwrap();
        let bytes = with_segment(&encoded, |block, raw| raw.len = block.len() as u64 - 1);
        assert_corrupted(decode_object(&bytes), "invalid footer entry");
    }

    #[test]
    fn test_format_rejects_damaged_compressed_segments() {
        let payload = (0..4096u32).flat_map(|i| (i % 300).to_be_bytes());
        let record = entry_of(1, payload.collect::<Vec<_>>());
        let encoded = encode_object(compressed_header(), std::slice::from_ref(&record)).unwrap();
        let entry = &encoded.footer[0];
        let start = entry.segment_offset as usize;
        let block = &encoded.bytes[start..start + entry.segment_len as usize];
        assert!(entry.saved_len() > 0);

        let mut decoded_wrong = 0;
        for position in 0..block.len() {
            let mut damaged = block.to_vec();
            damaged[position] ^= 0x55;
            // The checksum covers the stored bytes, so it catches the damage
            // before the block is decompressed.
            assert_corrupted(
                decode_segment(&damaged, entry),
                "segment of region 4294967297(1, 1) checksum mismatch",
            );

            // With a matching checksum the block does not decode, or the
            // checksum of the raw bytes catches what it decodes to.
            let refreshed = FooterEntry {
                segment_crc32: crc32fast::hash(&damaged),
                ..entry.clone()
            };
            match decode_segment(&damaged, &refreshed) {
                Ok(records) => assert_eq!([&record], records.iter().collect::<Vec<_>>()[..]),
                Err(Error::CorruptedWalObject { reason, .. }) => {
                    decoded_wrong += usize::from(reason.starts_with("raw segment of region"));
                }
                Err(error) => panic!("unexpected error {error:?}"),
            }
        }
        assert!(decoded_wrong > 0);

        // Neither does a block that was cut short, down to an empty one, which
        // is refused with the footer.
        for len in 0..block.len() {
            let bytes = with_segment(&encoded, |block, _| block.truncate(len));
            let reason = if len == 0 {
                "invalid footer entry"
            } else {
                "does not decode to 16408 bytes"
            };
            assert_corrupted(decode_object(&bytes), reason);
        }
    }

    /// A block that decodes to the right length with a wrong payload, as a
    /// defect of the compressor would write it: every checksum of stored bytes
    /// matches.
    #[test]
    fn test_format_rejects_a_block_of_other_raw_bytes() {
        let mut fixture = LZ4_FIXTURE.to_vec();
        // The first literal `Q` of the payload, which the match repeats.
        assert_eq!(b'Q', fixture[HEADER_LEN + 26]);
        fixture[HEADER_LEN + 26] = b'R';
        refresh_stored_checksums(&mut fixture);
        assert_corrupted(
            decode_object(&fixture),
            "raw segment of region 4294967297(1, 1) checksum mismatch",
        );
    }

    /// Returns an encoded object that holds the only segment of `encoded`
    /// after `edit`, which changes the stored bytes and what the footer entry
    /// says about the raw segment. The footer entry, offsets, lengths and
    /// checksums of the object match the edited segment.
    fn with_segment(
        encoded: &EncodedObject,
        edit: impl FnOnce(&mut Vec<u8>, &mut RawSegment),
    ) -> Vec<u8> {
        let mut entry = encoded.footer[0].clone();
        let end = HEADER_LEN + entry.segment_len as usize;
        let mut segment = encoded.bytes[HEADER_LEN..end].to_vec();
        edit(&mut segment, entry.raw.as_mut().unwrap());
        entry.segment_len = segment.len() as u64;

        let mut output = BytesMut::from(&encoded.bytes[..HEADER_LEN]);
        output.put_slice(&segment);
        encode_footer(&[entry], &mut output).unwrap();
        let trailer = FixedTrailer {
            footer_offset: (HEADER_LEN + segment.len()) as u64,
            ..encoded.trailer
        };
        encode_trailer(trailer, &mut output);
        let mut bytes = output.to_vec();
        refresh_stored_checksums(&mut bytes);
        bytes
    }

    /// An object with an entry of region (1, 1) and the release records of
    /// regions (2, 1) and (3, 0), frozen under `tests/compatibility`.
    const FIXTURE_RELEASE: &[u8] =
        include_bytes!("../../../../tests/compatibility/wal/object_store/release_record.wal");

    fn release_fixture_records() -> Vec<Record> {
        let releases = BTreeMap::from([
            (RegionId::new(2, 1), (2 << 20) | 1),
            (RegionId::new(3, 0), u64::MAX),
        ]);
        [
            (RegionId::new(1, 1), Bytes::from_static(b"a1")),
            (RELEASE_REGION_ID, encode_releases(&releases)),
        ]
        .into_iter()
        .map(|(region_id, payload)| Record {
            region_id,
            entry_id: (3 << 20) | 1,
            payload,
        })
        .collect()
    }

    #[test]
    fn test_format_matches_release_record_fixture() {
        let header = Header {
            version: FormatVersion::V1,
            object_seq: 3,
            epoch: 2,
            prev: Some(ChainLink {
                object_seq: 2,
                epoch: 2,
            }),
            reclaim_boundary: 1,
        };
        let encoded = encode_object(header.clone(), &release_fixture_records()).unwrap();
        assert_eq!(FIXTURE_RELEASE, encoded.bytes.as_ref());

        // The object is a version 1 object whose last segment holds the
        // release records, so a reader that predates them decodes it.
        assert_eq!([0, 1], FIXTURE_RELEASE[8..10]);
        let decoded = decode_object(FIXTURE_RELEASE).unwrap();
        assert_eq!(header, decoded.header);
        assert_eq!(release_fixture_records(), decoded.records);
        assert_eq!(
            vec![
                Release {
                    region_id: RegionId::new(2, 1),
                    entry_id: (2 << 20) | 1,
                },
                Release {
                    region_id: RegionId::new(3, 0),
                    entry_id: u64::MAX,
                },
            ],
            decode_releases(&decoded.records[1].payload).unwrap()
        );
    }

    #[test]
    fn test_format_rejects_invalid_release_records() {
        let one = BTreeMap::from([(RegionId::new(1, 1), 1)]);
        let encoded = encode_releases(&one);
        for (payload, reason) in [
            (&[0, 0, 0, 0][..], "declare 0 records in 0 bytes"),
            (
                &encoded[..encoded.len() - 1],
                "declare 1 records in 15 bytes",
            ),
        ] {
            assert_corrupted(decode_releases(payload), reason);
        }
        let mut unordered = encode_releases(&BTreeMap::from([
            (RegionId::new(1, 1), 1),
            (RegionId::new(1, 2), 1),
        ]))
        .to_vec();
        unordered[4..12].copy_from_slice(&RegionId::new(1, 2).as_u64().to_be_bytes());
        assert_corrupted(decode_releases(&unordered), "not strictly ordered");
    }

    fn assert_corrupted<T: std::fmt::Debug>(result: Result<T>, expected_reason: &str) {
        match result {
            Err(Error::CorruptedWalObject { reason, .. }) => assert!(
                reason.contains(expected_reason),
                "expected reason to contain {expected_reason:?}, actual {reason:?}"
            ),
            other => panic!("expected a corrupted object error, actual {other:?}"),
        }
    }
}
