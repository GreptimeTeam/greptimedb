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

//! Partial counts over a single, non-repeated string leaf in a Parquet row group.
//!
//! A page stores only non-null IDs. Count the maximum definition levels to bound
//! the ID stream (including its last, possibly padded, group of eight). No row
//! positions are needed for a whole-group count. Discard all partial work if any
//! page requires the ordinary Arrow reader.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Encoding, Type};
use parquet::column::page::Page;
use parquet::errors::Result;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::serialized_reader::SerializedPageReader;
use store_api::region_engine::DictionaryCounts;

const MAX_KEYS: usize = 256;
const MAX_DICTIONARY_BYTES: usize = 256 * 1024;

/// Count an entire scalar string chunk when exact statistics prove a single
/// non-null value. NULL rows form a separate group, even in a constant chunk.
pub(crate) fn constant_counts(column: &ColumnChunkMetaData, rows: i64) -> Option<DictionaryCounts> {
    let def_level = string_chunk_def_level(column, rows)?;
    if def_level > 1 {
        return None;
    }
    let stats = column.statistics()?;
    let nulls = i64::try_from(stats.null_count_opt()?).ok()?;
    if nulls > rows || (def_level == 0 && nulls != 0) {
        return None;
    }
    if nulls == rows {
        return (stats.min_bytes_opt().is_none() && stats.max_bytes_opt().is_none())
            .then(|| vec![(None, rows)]);
    }
    if !stats.min_is_exact() || !stats.max_is_exact() {
        return None;
    }
    let min = stats.min_bytes_opt()?;
    if min.len() > MAX_DICTIONARY_BYTES || min != stats.max_bytes_opt()? {
        return None;
    }
    let mut counts = vec![(
        Some(std::str::from_utf8(min).ok()?.to_owned()),
        rows - nulls,
    )];
    if nulls != 0 {
        counts.push((None, nulls));
    }
    Some(counts)
}

/// Reject known incompatible chunks before requesting bytes. Older writers may
/// omit the encoding mask, so the decoder must still check every data page.
pub(super) fn chunk_range(column: &ColumnChunkMetaData, rows: i64) -> Option<Range<u64>> {
    if !(1..=3).contains(&string_chunk_def_level(column, rows)?)
        || column
            .page_encoding_stats_mask()
            .is_some_and(|mask| !mask.is_only(Encoding::RLE_DICTIONARY))
    {
        return None;
    }
    let start = u64::try_from(column.dictionary_page_offset()?).ok()?;
    let end = start.checked_add(u64::try_from(column.compressed_size()).ok()?)?;
    let data = u64::try_from(column.data_page_offset()).ok()?;
    // Bound the on-disk probe as well as the decoded dictionary. Otherwise a
    // wide dictionary gets decompressed twice, first here and again by Arrow.
    if data.checked_sub(start)? > MAX_DICTIONARY_BYTES as u64 {
        return None;
    }
    (start < data && data < end).then_some(start..end)
}

/// Returns no counts for unsupported encodings. Propagate page read errors.
pub(super) fn count(
    column: &ColumnChunkMetaData,
    bytes: Bytes,
    rows: usize,
) -> Result<Option<DictionaryCounts>> {
    // The cache returns only this column chunk. Rebase its page offsets so the
    // standard page reader can decompress it directly from Bytes.
    let Some(offset) = column
        .dictionary_page_offset()
        .and_then(|start| column.data_page_offset().checked_sub(start))
    else {
        return Ok(None);
    };
    if offset <= 0 || bytes.len() as i64 != column.compressed_size() {
        return Ok(None);
    }
    let local = column
        .clone()
        .into_builder()
        .set_dictionary_page_offset(Some(0))
        .set_data_page_offset(offset)
        .build()?;
    let mut pages = SerializedPageReader::new(Arc::new(bytes), &local, rows, None)?;
    let Some(Page::DictionaryPage {
        buf,
        num_values,
        encoding: Encoding::PLAIN,
        ..
    }) = pages.next().transpose()?
    else {
        return Ok(None);
    };
    let Some(keys) = dictionary(&buf, num_values as usize) else {
        return Ok(None);
    };
    let mut counts = vec![0; keys.len()];
    let mut remaining = rows;
    let mut nulls = 0;
    for page in pages {
        let Page::DataPage {
            buf,
            num_values,
            encoding: Encoding::RLE_DICTIONARY,
            def_level_encoding: Encoding::RLE,
            ..
        } = page?
        else {
            return Ok(None);
        };
        let len = num_values as usize;
        if len > remaining {
            return Ok(None);
        }
        let Some(missing) = count_page(
            &buf,
            len,
            column.column_descr().max_def_level(),
            &mut counts,
        ) else {
            return Ok(None);
        };
        nulls += missing;
        remaining -= len;
    }
    if remaining != 0
        || column
            .statistics()
            .and_then(|s| s.null_count_opt())
            .is_some_and(|n| n != nulls as u64)
    {
        return Ok(None);
    }

    // Positions are local to the chunk. Resolve names before merging with other chunks.
    let mut output = DictionaryCounts::with_capacity(keys.len() + 1);
    if nulls > 0 {
        output.push((None, nulls as i64));
    }
    for (key, count) in keys.into_iter().zip(counts) {
        if count > 0 {
            output.push((Some(key.to_owned()), count as i64));
        }
    }
    Ok(Some(output))
}

// Both paths require exactly one value or NULL per row, never repeated values.
fn string_chunk_def_level(column: &ColumnChunkMetaData, rows: i64) -> Option<i16> {
    let desc = column.column_descr();
    (rows > 0
        && column.num_values() == rows
        && column.column_type() == Type::BYTE_ARRAY
        && desc.max_rep_level() == 0)
        .then(|| desc.max_def_level())
}

fn dictionary(mut data: &[u8], len: usize) -> Option<Vec<&str>> {
    if len > MAX_KEYS || data.len() > MAX_DICTIONARY_BYTES {
        return None;
    }
    let mut keys = Vec::with_capacity(len);
    for _ in 0..len {
        let (value, rest) = length_prefixed(data)?;
        keys.push(std::str::from_utf8(value).ok()?);
        data = rest;
    }
    data.is_empty().then_some(keys)
}

fn length_prefixed(data: &[u8]) -> Option<(&[u8], &[u8])> {
    let (len, data) = data.split_first_chunk::<4>()?;
    data.split_at_checked(u32::from_le_bytes(*len) as usize)
}

fn count_page(data: &[u8], rows: usize, max_level: i16, counts: &mut [usize]) -> Option<usize> {
    let (levels, ids) = length_prefixed(data)?;
    let valid = match max_level {
        1 => count_valid::<1>(levels, rows, 1)?,
        2 | 3 => count_valid::<2>(levels, rows, max_level as u8)?,
        _ => return None,
    };
    if valid != 0 {
        let (&width, data) = ids.split_first()?;
        // Specialize the unpack loop so shifts and masks are constants.
        match width {
            0 => {
                visit_runs::<0>(data, valid, |_| Some(()))?;
                *counts.first_mut()? += valid;
            }
            1 => count_ids::<1>(data, valid, counts)?,
            2 => count_ids::<2>(data, valid, counts)?,
            3 => count_ids::<3>(data, valid, counts)?,
            4 => count_ids::<4>(data, valid, counts)?,
            5 => count_ids::<5>(data, valid, counts)?,
            6 => count_ids::<6>(data, valid, counts)?,
            7 => count_ids::<7>(data, valid, counts)?,
            8 => count_ids::<8>(data, valid, counts)?,
            _ => return None,
        }
    }
    Some(rows - valid)
}

fn count_valid<const WIDTH: usize>(data: &[u8], rows: usize, max: u8) -> Option<usize> {
    let mut valid = 0;
    visit_runs::<WIDTH>(data, rows, |run| {
        match run {
            Run::Repeated(level, len) if level <= max => {
                if level == max {
                    valid += len;
                }
            }
            Run::Repeated(..) => return None,
            Run::Packed(data, len) => {
                // Each word holds 64 one-bit or 32 two-bit levels. For two-bit
                // levels leave one bit per matching pair before popcount.
                let mut remaining = len;
                for bytes in data.chunks(8) {
                    let mut word = [0; 8];
                    word[..bytes.len()].copy_from_slice(bytes);
                    let used = remaining.min(64 / WIDTH);
                    let bits = u64::from_le_bytes(word) & (u64::MAX >> (64 - used * WIDTH));
                    let both = (bits & (bits >> 1)) & 0x5555_5555_5555_5555;
                    let matches = match max {
                        1 => bits,
                        2 if both != 0 => return None,
                        2 => (bits >> 1) & 0x5555_5555_5555_5555,
                        _ => both,
                    };
                    valid += matches.count_ones() as usize;
                    remaining -= used;
                }
            }
        }
        Some(())
    })?;
    Some(valid)
}

fn count_ids<const WIDTH: usize>(data: &[u8], len: usize, counts: &mut [usize]) -> Option<()> {
    visit_runs::<WIDTH>(data, len, |run| {
        match run {
            Run::Repeated(id, n) => *counts.get_mut(id as usize)? += n,
            Run::Packed(data, mut n) => {
                for group in data.as_chunks::<WIDTH>().0 {
                    let mut word = [0; 8];
                    word[..WIDTH].copy_from_slice(group);
                    let bits = u64::from_le_bytes(word);
                    for i in 0..n.min(8) {
                        let id = (bits >> (i * WIDTH)) & ((1 << WIDTH) - 1);
                        *counts.get_mut(id as usize)? += 1;
                    }
                    n = n.saturating_sub(8);
                }
            }
        }
        Some(())
    })
}

enum Run<'a> {
    Repeated(u8, usize),
    Packed(&'a [u8], usize),
}

/// Parquet hybrid RLE/bit-packing. Only the last packed run may contain padding.
fn visit_runs<const WIDTH: usize>(
    mut data: &[u8],
    mut remaining: usize,
    mut visit: impl FnMut(Run<'_>) -> Option<()>,
) -> Option<()> {
    while remaining > 0 {
        let header = run_header(&mut data)?;
        let len = header >> 1;
        if header & 1 == 0 {
            remaining = remaining.checked_sub(len)?;
            let value = if WIDTH == 0 {
                0
            } else {
                *data.split_off_first()?
            };
            if usize::from(value) >= 1 << WIDTH {
                return None;
            }
            visit(Run::Repeated(value, len))?;
        } else {
            let slots = len.checked_mul(8)?;
            let used = remaining.min(slots);
            if slots - used >= 8 {
                return None;
            }
            let packed = data.split_off(..len.checked_mul(WIDTH)?)?;
            visit(Run::Packed(packed, used))?;
            remaining -= used;
        }
    }
    data.is_empty().then_some(())
}

fn run_header(data: &mut &[u8]) -> Option<usize> {
    let mut value = 0u64;
    for shift in (0..35).step_by(7) {
        let byte = *data.split_off_first()?;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 128 {
            return (2..=u64::from(u32::MAX))
                .contains(&value)
                .then_some(value as usize);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use datatypes::arrow::array::StringArray;
    use datatypes::arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::EncodingMask;
    use parquet::file::properties::WriterProperties;
    use parquet::file::statistics::Statistics;

    use super::*;

    fn encode(values: Vec<Option<&str>>, limit: usize) -> (ColumnChunkMetaData, Bytes) {
        let batch = RecordBatch::try_from_iter_with_nullable([(
            "key",
            Arc::new(StringArray::from(values)) as datatypes::arrow::array::ArrayRef,
            true,
        )])
        .unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_page_size_limit(limit)
            .set_data_page_row_count_limit(32)
            .set_write_batch_size(16)
            .build();
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let metadata = writer.close().unwrap();
        let column = metadata.row_group(0).column(0).clone();
        let (start, len) = column.byte_range();
        (
            column,
            Bytes::from(data).slice(start as usize..(start + len) as usize),
        )
    }

    #[test]
    fn constant_counts_keep_null_and_empty_groups_separate() {
        let (all_null, _) = encode(vec![None; 3], 4096);
        assert_eq!(constant_counts(&all_null, 3), Some(vec![(None, 3)]));
        let (constant, _) = encode(vec![Some("λ"), None, Some("λ")], 4096);
        assert_eq!(
            constant_counts(&constant, 3),
            Some(vec![(Some("λ".to_owned()), 2), (None, 1)])
        );
        assert!(constant_counts(&constant, 2).is_none());
        let (mixed, _) = encode(vec![Some("a"), Some("b")], 4096);
        assert!(constant_counts(&mixed, 2).is_none());
        let (empty, _) = encode(vec![Some(""); 3], 4096);
        assert_eq!(
            constant_counts(&empty, 3),
            Some(vec![(Some(String::new()), 3)])
        );
    }

    #[test]
    fn constant_counts_require_exact_statistics() {
        let (constant, _) = encode(vec![Some("a"); 3], 4096);
        let Statistics::ByteArray(stats) = constant.statistics().unwrap() else {
            panic!("expected byte array statistics");
        };
        for stats in [
            stats.clone().with_min_is_exact(false),
            stats.clone().with_max_is_exact(false),
        ] {
            let truncated = constant
                .clone()
                .into_builder()
                .set_statistics(Statistics::ByteArray(stats))
                .build()
                .unwrap();
            assert!(constant_counts(&truncated, 3).is_none());
        }
        // A missing null count is not zero. All-null chunks cannot have bounds.
        for nulls in [None, Some(3), Some(4)] {
            let stats =
                Statistics::byte_array(Some("a".into()), Some("a".into()), None, nulls, false);
            let invalid = constant
                .clone()
                .into_builder()
                .set_statistics(stats)
                .build()
                .unwrap();
            assert!(constant_counts(&invalid, 3).is_none());
        }
        let missing = constant.into_builder().clear_statistics().build().unwrap();
        assert!(constant_counts(&missing, 3).is_none());
    }

    #[test]
    fn counts_pages_with_nulls_repeats_and_padded_ids() {
        let keys = [None, Some(""), Some("a"), Some("λ"), Some("z")];
        for cardinality in 2..=keys.len() {
            let mut values = vec![Some("a"); 32];
            values.extend([None; 32]);
            values.extend((0..99).map(|i| keys[i % cardinality]));
            let mut expected = BTreeMap::new();
            for key in &values {
                *expected.entry(key.map(str::to_owned)).or_insert(0i64) += 1;
            }
            let rows = values.len();
            let (column, data) = encode(values, 4096);
            let counts = count(&column, data, rows).unwrap().unwrap();
            assert_eq!(counts.into_iter().collect::<BTreeMap<_, _>>(), expected);
        }
    }

    #[test]
    fn skip_known_mixed_chunks_before_fetching() {
        let (column, bytes) = encode(vec![Some("a"); 64], 4096);
        let range = chunk_range(&column, 64).unwrap();
        assert_eq!(range.end - range.start, bytes.len() as u64);
        assert!(chunk_range(&column, 63).is_none());

        let mask =
            EncodingMask::new_from_encodings([Encoding::RLE_DICTIONARY, Encoding::PLAIN].iter());
        let mixed = column
            .into_builder()
            .set_page_encoding_stats_mask(mask)
            .build()
            .unwrap();
        assert!(chunk_range(&mixed, 64).is_none());
    }

    #[test]
    fn skip_large_dictionary_before_fetching() {
        let value = "x".repeat(MAX_DICTIONARY_BYTES);
        let (column, _) = encode(vec![Some(&value), Some("y")], MAX_DICTIONARY_BYTES * 2);
        assert!(
            column.data_page_offset() - column.dictionary_page_offset().unwrap()
                > MAX_DICTIONARY_BYTES as i64
        );
        assert!(chunk_range(&column, 2).is_none());
    }

    #[test]
    fn real_dictionary_widths_and_cardinality_limit() {
        let keys: Vec<_> = (0..=MAX_KEYS).map(|i| format!("key-{i}")).collect();
        for len in [1, 2, 3, 7, 9, 17, 33, 65, 129, MAX_KEYS, MAX_KEYS + 1] {
            let values = keys[..len].iter().map(|k| Some(k.as_str())).collect();
            let (column, bytes) = encode(values, 65536);
            let counts = count(&column, bytes, len).unwrap();
            if len > MAX_KEYS {
                assert!(counts.is_none());
                continue;
            }
            let counts = counts.unwrap().into_iter().collect::<BTreeMap<_, _>>();
            assert_eq!(counts.len(), len);
            for key in &keys[..len] {
                assert_eq!(counts[&Some(key.clone())], 1);
            }
        }
    }

    #[test]
    fn mixed_encoding_discards_the_entire_row_group() {
        let mut values = vec![Some("a"); 32];
        values.extend([Some("longer than the dictionary limit"); 32]);
        values.extend([Some("plain"); 32]);
        let (column, data) = encode(values, 12);
        assert!(column.dictionary_page_offset().is_some());
        assert!(count(&column, data, 96).unwrap().is_none());
    }

    #[test]
    fn definition_levels_exclude_parents_and_trailing_padding() {
        for max in [2, 3] {
            for n in 1..=96usize {
                let groups = n.div_ceil(8);
                let mut encoded = vec![(groups * 2 + 1) as u8];
                encoded.resize(1 + groups * 2, 0);
                let mut expected = 0;
                for i in 0..groups * 8 {
                    let level = if i < n { i as u8 % (max + 1) } else { max };
                    encoded[1 + i / 4] |= level << (2 * (i % 4));
                    expected += usize::from(i < n && level == max);
                }
                assert_eq!(count_valid::<2>(&encoded, n, max), Some(expected));
            }
        }
    }

    #[test]
    fn all_supported_id_widths_ignore_final_padding() {
        for width in 0..=8 {
            let cardinality = 1usize << width;
            // 13 present rows, two groups of eight IDs. Padding must not add
            // three extra occurrences of the first dictionary entry.
            let mut data = vec![2, 0, 0, 0, 26, 1, width, 5];
            let mut expected = vec![0; cardinality];
            for group in 0..2 {
                let mut bits = 0u64;
                for i in 0..8 {
                    let row = group * 8 + i;
                    if row >= 13 {
                        break;
                    }
                    let id = (row * 71 + 13) % cardinality;
                    expected[id] += 1;
                    bits |= (id as u64) << (i * usize::from(width));
                }
                data.extend_from_slice(&bits.to_le_bytes()[..usize::from(width)]);
            }
            let mut actual = vec![0; cardinality];
            assert_eq!(count_page(&data, 13, 1, &mut actual), Some(0));
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn truncated_or_invalid_runs_decline() {
        for input in [
            &[0][..],
            &[1],
            &[0x80],
            &[3],
            &[4, 0],
            &[2, 3],
            &[3, 0, 0, 1],
            &[0xff; 5],
        ] {
            assert!(count_ids::<2>(input, 1, &mut [0; 2]).is_none(), "{input:?}");
        }
        assert!(count_valid::<2>(&[3, 3, 0], 1, 2).is_none());
        assert!(count_ids::<1>(&[2, 2], 1, &mut [0; 3]).is_none());
        assert!(dictionary(&[5, 0, 0, 0, 1], 1).is_none());
        assert!(dictionary(&[1, 0, 0, 0, 255], 1).is_none());
        assert!(dictionary(&[], MAX_KEYS + 1).is_none());
    }
}
