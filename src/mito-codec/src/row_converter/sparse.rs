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

mod checked;

use std::collections::{HashMap, HashSet};
use std::hash::Hasher;
use std::sync::Arc;

use api::v1::SemanticType;
use bytes::BufMut;
use common_recordbatch::filter::SimpleFilterEvaluator;
use datatypes::prelude::ConcreteDataType;
use datatypes::value::{Value, ValueRef};
use fxhash::FxHasher;
use memcomparable::{Deserializer, Serializer};
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::storage::ColumnId;
use store_api::storage::consts::ReservedColumnId;

use crate::error::{
    DeserializeFieldSnafu, InvalidSparsePrimaryKeySnafu, Result, SerializeFieldSnafu,
    UnsupportedOperationSnafu,
};
use crate::key_values::KeyValue;
use crate::primary_key_filter::SparsePrimaryKeyFilter;
use crate::row_converter::dense::SortField;
pub use crate::row_converter::sparse::checked::{SparseLabel, SparsePrimaryKeyView};
use crate::row_converter::{CompositeValues, PrimaryKeyCodec, PrimaryKeyFilter};

/// A codec for sparse keys with reserved table ID and TSID columns.
///
/// ## Encoding format
/// Each primary key is encoded as a sequence of `(column_id, value)` pairs:
/// - Keys start with reserved `table_id` (uint32) and `tsid` (uint64).
/// - String tags follow the reserved prefix; null tags are omitted.
///
/// The `column_id` is encoded as a 4-byte big-endian integer, and the value is encoded
/// using memcomparable serialization.
///
/// `decode_leftmost` returns the reserved `table_id` value.
///
/// ## Requirements
/// Encoders supply columns in the layout's order using stable physical-region IDs.
/// New keys keep the longest prefix of whole labels that fits [`MAX_SPARSE_KEY_BYTES`].
#[derive(Clone, Debug)]
pub struct SparsePrimaryKeyCodec {
    inner: Arc<SparsePrimaryKeyCodecInner>,
}

#[derive(Debug, Clone)]
struct SparsePrimaryKeyCodecInner {
    fields: Option<Vec<(ColumnId, SortField)>>,
    // Internal fields
    table_id_field: SortField,
    // Internal fields
    tsid_field: SortField,
    // User defined label field
    label_field: SortField,
    // Columns in primary key
    //
    // None means all unknown columns is primary key(`Self::label_field`).
    columns: Option<HashSet<ColumnId>>,
}

/// Sparse values representation.
///
/// Callers must not insert a column id that is already present; otherwise
/// the existing entry will shadow the newly inserted value on lookup.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SparseValues {
    values: Vec<(ColumnId, Value)>,
}

impl SparseValues {
    /// Creates an empty [`SparseValues`].
    pub fn new() -> Self {
        Self { values: Vec::new() }
    }

    /// Creates an empty [`SparseValues`] with space reserved for `cap` entries.
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            values: Vec::with_capacity(cap),
        }
    }

    /// Returns the value of the given column, or [`Value::Null`] if the column is not present.
    pub fn get_or_null(&self, column_id: ColumnId) -> &Value {
        for (id, value) in &self.values {
            if *id == column_id {
                return value;
            }
        }
        &Value::Null
    }

    /// Returns the value of the given column, or [`None`] if the column is not present.
    pub fn get(&self, column_id: &ColumnId) -> Option<&Value> {
        for (id, value) in &self.values {
            if id == column_id {
                return Some(value);
            }
        }
        None
    }

    /// Appends a new `(column_id, value)` pair.
    ///
    /// Append-only: the caller must ensure `column_id` is not already present.
    pub fn insert(&mut self, column_id: ColumnId, value: Value) {
        self.values.push((column_id, value));
    }

    /// Returns an iterator over all stored column id/value pairs.
    pub fn iter(&self) -> impl Iterator<Item = (&ColumnId, &Value)> {
        self.values.iter().map(|(id, value)| (id, value))
    }
}

/// The column id of the tsid.
pub const RESERVED_COLUMN_ID_TSID: ColumnId = ReservedColumnId::tsid();
/// The column id of the table id.
pub const RESERVED_COLUMN_ID_TABLE_ID: ColumnId = ReservedColumnId::table_id();
/// The size of the column id in the encoded sparse row.
pub const COLUMN_ID_ENCODE_SIZE: usize = 4;
/// Maximum size of a newly encoded sparse primary key, including its reserved prefix.
pub const MAX_SPARSE_KEY_BYTES: usize = 16 * 1024 * 1024;

/// Column ID, non-null and nonempty markers, plus nine bytes per eight string bytes.
fn encoded_label_len(value_len: usize) -> usize {
    6 + value_len.div_ceil(8) * 9
}

// Fixed byte offsets for reserved columns in the sparse encoding.
// Layout: [table_id_col_id: 4B][marker: 1B][table_id: 4B][tsid_col_id: 4B][marker: 1B][tsid: 8B]
/// Byte offset to the table_id value (after its 4-byte column id).
const TABLE_ID_VALUE_OFFSET: usize = COLUMN_ID_ENCODE_SIZE;
/// Byte offset to the tsid value (after 9-byte table_id entry + 4-byte tsid column id).
const TSID_VALUE_OFFSET: usize = COLUMN_ID_ENCODE_SIZE + 5 + COLUMN_ID_ENCODE_SIZE;
/// Byte offset where tag columns start (after 9-byte table_id + 13-byte tsid entries).
const TAGS_START_OFFSET: usize = COLUMN_ID_ENCODE_SIZE + 5 + COLUMN_ID_ENCODE_SIZE + 9;

/// Returns the encoded byte length and number of non-null labels that fit in a new
/// sparse key. Columnar merges need the same whole-label cutoff as `encode_to_vec`
/// without materializing the key. Labels must be in encoding order.
pub fn sparse_key_size<'a>(labels: impl Iterator<Item = &'a str>) -> (usize, usize) {
    let mut bytes = TAGS_START_OFFSET;
    let mut count = 0;
    for label in labels {
        let len = encoded_label_len(label.len());
        if len > MAX_SPARSE_KEY_BYTES - bytes {
            break;
        }
        bytes += len;
        count += 1;
    }
    (bytes, count)
}

/// Order-preserving sparse key containing only the reserved series columns.
pub fn encode_series_prefix(table_id: u32, tsid: u64) -> [u8; TAGS_START_OFFSET] {
    let mut prefix = [0; TAGS_START_OFFSET];
    let mut out = prefix.as_mut_slice();
    out.put_u32(RESERVED_COLUMN_ID_TABLE_ID);
    out.put_u8(1);
    out.put_u32(table_id);
    out.put_u32(RESERVED_COLUMN_ID_TSID);
    out.put_u8(1);
    out.put_u64(tsid);
    prefix
}

/// Reads IDs from a sparse key whose encoding has already been established.
pub fn read_prevalidated_series_ids(key: &[u8]) -> Option<(u32, u64)> {
    let prefix = key.first_chunk::<TAGS_START_OFFSET>()?;
    let table_id = u32::from_be_bytes(prefix[TABLE_ID_VALUE_OFFSET + 1..].first_chunk().copied()?);
    let tsid = u64::from_be_bytes(prefix[TSID_VALUE_OFFSET + 1..].first_chunk().copied()?);
    Some((table_id, tsid))
}

/// Validates complete sparse keys without materializing their values.
///
/// Scratch buffers retain capacity between keys; validation does not depend on region metadata.
#[derive(Default)]
pub struct SparsePrimaryKeyValidator {
    column_ids: Vec<ColumnId>,
    label_buf: Vec<u8>,
}

impl SparsePrimaryKeyValidator {
    /// Checks the prefix, all label framing and UTF-8, and rejects duplicate or reserved labels.
    pub fn validate(&mut self, bytes: &[u8]) -> Result<()> {
        self.column_ids.clear();
        validate_prefix(bytes)?;
        collect_label_ids(bytes, &mut self.column_ids, &mut self.label_buf)?;
        reject_duplicate_column_ids(&mut self.column_ids)
    }

    /// Checks the key like [`Self::validate`] and additionally requires its labels in the order
    /// `metadata` declares them by name.
    ///
    /// A reader looks a series up by re-encoding its labels in label-name order, so a key that
    /// carries them in another order, or a label the region does not declare, is a series no
    /// reader can find again.
    pub fn validate_name_order(&mut self, bytes: &[u8], metadata: &RegionMetadata) -> Result<()> {
        self.column_ids.clear();
        validate_prefix(bytes)?;
        collect_label_ids(bytes, &mut self.column_ids, &mut self.label_buf)?;
        let mut previous = None;
        for &column_id in &self.column_ids {
            let label = metadata
                .column_by_id(column_id)
                .filter(|column| column.semantic_type == SemanticType::Tag)
                .context(InvalidSparsePrimaryKeySnafu {
                    reason: "sparse key carries a label the region does not declare",
                })?;
            let name = label.column_schema.name.as_str();
            ensure!(
                previous.is_none_or(|previous| previous < name),
                InvalidSparsePrimaryKeySnafu {
                    reason: "sparse key labels are not in label-name order",
                }
            );
            previous = Some(name);
        }
        // Sorts `column_ids`, so it must not run before the walk above.
        reject_duplicate_column_ids(&mut self.column_ids)
    }
}

/// Rejects a sparse key that carries the same label column id twice.
fn reject_duplicate_column_ids(column_ids: &mut [ColumnId]) -> Result<()> {
    column_ids.sort_unstable();
    ensure!(
        !column_ids.windows(2).any(|pair| pair[0] == pair[1]),
        InvalidSparsePrimaryKeySnafu {
            reason: "duplicate column id in sparse key",
        }
    );
    Ok(())
}

/// Walks the labels of a complete sparse key, checking framing, UTF-8 and reserved ids, and
/// pushes their column ids to `column_ids` in the order the key stores them.
fn collect_label_ids(
    bytes: &[u8],
    column_ids: &mut Vec<ColumnId>,
    label_buf: &mut Vec<u8>,
) -> Result<()> {
    let mut remaining = &bytes[TAGS_START_OFFSET..];
    while !remaining.is_empty() {
        let id = remaining.first_chunk::<COLUMN_ID_ENCODE_SIZE>().context(
            InvalidSparsePrimaryKeySnafu {
                reason: "truncated label column id",
            },
        )?;
        let column_id = u32::from_be_bytes(*id);
        ensure!(
            !ReservedColumnId::is_reserved(column_id),
            InvalidSparsePrimaryKeySnafu {
                reason: "reserved column id in sparse labels",
            }
        );
        column_ids.push(column_id);
        let encoded = &remaining[COLUMN_ID_ENCODE_SIZE..];
        let (length, ascii) = crate::row_converter::encoded_string_info::<true>(encoded)
            .context(DeserializeFieldSnafu)?;
        let encoded = &encoded[..length];
        // Framing is already checked; ASCII needs no unchunking to establish valid UTF-8.
        if !ascii {
            label_buf.clear();
            label_buf.reserve(length);
            Deserializer::new(&encoded[1..])
                .read_bytes_into(label_buf)
                .context(DeserializeFieldSnafu)?;
            std::str::from_utf8(label_buf).map_err(|_| {
                InvalidSparsePrimaryKeySnafu {
                    reason: "label is not valid UTF-8",
                }
                .build()
            })?;
        }
        remaining = &remaining[COLUMN_ID_ENCODE_SIZE + length..];
    }
    Ok(())
}

/// Inline capacity for the small-vec fast path of [`SparseOffsetsCache`].
///
/// Most sparse primary keys carry only a handful of tags, so a linear scan
/// over a short `Vec` beats a `HashMap` lookup. Tags beyond this capacity
/// spill into the overflow `HashMap`.
const SPARSE_OFFSETS_INLINE_CAP: usize = 32;

/// A lazily populated cache of tag column offsets inside a sparse primary key.
#[derive(Debug, Clone)]
pub struct SparseOffsetsCache {
    /// Small-vec fast path. Reserves [`SPARSE_OFFSETS_INLINE_CAP`] slots on
    /// the first insert.
    inline: Vec<(ColumnId, usize)>,
    /// Overflow for columns beyond the inline capacity. Lazily allocated.
    overflow: HashMap<ColumnId, usize>,
    /// Next byte position in the pk to resume parsing from.
    cursor: usize,
    /// True once the decoder has walked past the last tag column (or stopped
    /// on an unknown column id); no further offsets can be discovered.
    finished: bool,
}

impl Default for SparseOffsetsCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SparseOffsetsCache {
    pub fn new() -> Self {
        Self {
            inline: Vec::new(),
            overflow: HashMap::new(),
            cursor: TAGS_START_OFFSET,
            finished: false,
        }
    }

    pub fn clear(&mut self) {
        self.inline.clear();
        self.overflow.clear();
        self.cursor = TAGS_START_OFFSET;
        self.finished = false;
    }

    /// Returns the cached offset for `column_id`, if any.
    fn get(&self, column_id: ColumnId) -> Option<usize> {
        for entry in &self.inline {
            if entry.0 == column_id {
                return Some(entry.1);
            }
        }
        self.overflow.get(&column_id).copied()
    }

    /// Records a new `(column_id, offset)` entry.
    fn insert(&mut self, column_id: ColumnId, offset: usize) {
        if self.inline.len() < SPARSE_OFFSETS_INLINE_CAP {
            if self.inline.capacity() == 0 {
                self.inline.reserve_exact(SPARSE_OFFSETS_INLINE_CAP);
            }
            self.inline.push((column_id, offset));
        } else {
            self.overflow.insert(column_id, offset);
        }
    }

    #[cfg(test)]
    fn contains(&self, column_id: ColumnId) -> bool {
        self.get(column_id).is_some()
    }
}

impl SparsePrimaryKeyCodec {
    /// Creates a new [`SparsePrimaryKeyCodec`] instance.
    pub fn from_columns(columns_ids: impl Iterator<Item = ColumnId>) -> Self {
        let columns = columns_ids.collect();
        Self {
            inner: Arc::new(SparsePrimaryKeyCodecInner {
                fields: None,
                table_id_field: SortField::new(ConcreteDataType::uint32_datatype()),
                tsid_field: SortField::new(ConcreteDataType::uint64_datatype()),
                label_field: SortField::new(ConcreteDataType::string_datatype()),
                columns: Some(columns),
            }),
        }
    }

    /// Creates a new [`SparsePrimaryKeyCodec`] instance.
    pub fn new(region_metadata: &RegionMetadataRef) -> Self {
        let fields = region_metadata
            .primary_key_columns()
            .map(|c| {
                (
                    c.column_id,
                    SortField::new(c.column_schema.data_type.clone()),
                )
            })
            .collect();
        Self::with_fields(fields)
    }

    /// Returns a new [`SparsePrimaryKeyCodec`] instance.
    ///
    /// It treats all unknown columns as primary key(label field).
    pub fn schemaless() -> Self {
        Self {
            inner: Arc::new(SparsePrimaryKeyCodecInner {
                fields: None,
                table_id_field: SortField::new(ConcreteDataType::uint32_datatype()),
                tsid_field: SortField::new(ConcreteDataType::uint64_datatype()),
                label_field: SortField::new(ConcreteDataType::string_datatype()),
                columns: None,
            }),
        }
    }

    /// Creates a schema-aware sparse codec.
    pub fn with_fields(fields: Vec<(ColumnId, SortField)>) -> Self {
        let mut codec = Self::from_columns(fields.iter().map(|f| f.0));
        Arc::make_mut(&mut codec.inner).fields = Some(fields);
        codec
    }

    /// Returns the field of the given column id.
    fn get_field(&self, column_id: ColumnId) -> Option<&SortField> {
        if let Some(columns) = &self.inner.columns
            && !columns.contains(&column_id)
        {
            return None;
        }
        match column_id {
            RESERVED_COLUMN_ID_TABLE_ID => Some(&self.inner.table_id_field),
            RESERVED_COLUMN_ID_TSID => Some(&self.inner.tsid_field),
            _ => Some(&self.inner.label_field),
        }
    }

    /// Encodes the given bytes into a [`SparseValues`].
    pub fn encode_to_vec<'a, I>(&self, row: I, buffer: &mut Vec<u8>) -> Result<()>
    where
        I: Iterator<Item = (ColumnId, ValueRef<'a>)>,
    {
        for (column_id, value) in row {
            if value.is_null() {
                continue;
            }

            if let Some(field) = self.get_field(column_id) {
                if let ValueRef::String(value) = &value
                    && encoded_label_len(value.len())
                        > MAX_SPARSE_KEY_BYTES.saturating_sub(buffer.len())
                {
                    break;
                }
                let mut serializer = Serializer::new(&mut *buffer);
                column_id
                    .serialize(&mut serializer)
                    .context(SerializeFieldSnafu)?;
                field.serialize(&mut serializer, &value)?;
            } else {
                // TODO(weny): handle the error.
                common_telemetry::warn!("Column {} is not in primary key, skipping", column_id);
            }
        }
        Ok(())
    }

    /// Appends raw labels to a sparse key, stopping before the first label that does not fit.
    pub fn encode_raw_tag_value<'a, I>(&self, row: I, buffer: &mut Vec<u8>) -> Result<()>
    where
        I: Iterator<Item = (ColumnId, &'a [u8])>,
    {
        self.encode_raw_tags(row, buffer, MAX_SPARSE_KEY_BYTES);
        Ok(())
    }

    fn encode_raw_tags<'a>(
        &self,
        row: impl Iterator<Item = (ColumnId, &'a [u8])>,
        buffer: &mut Vec<u8>,
        max_end: usize,
    ) {
        for (tag_column_id, tag_value) in row {
            let value_len = tag_value.len();
            let encoded_len = encoded_label_len(value_len);
            if encoded_len > max_end.saturating_sub(buffer.len()) {
                break;
            }
            buffer.reserve(encoded_len);
            buffer.put_u32(tag_column_id);
            buffer.put_u8(1);
            buffer.put_u8(!tag_value.is_empty() as u8);

            // Manual implementation of memcomparable::ser::Serializer::serialize_bytes
            // to avoid byte-by-byte put.
            let mut len = 0;
            let num_chucks = value_len / 8;
            let remainder = value_len % 8;

            for idx in 0..num_chucks {
                buffer.extend_from_slice(&tag_value[idx * 8..idx * 8 + 8]);
                len += 8;
                // append an extra byte that signals the number of significant bytes in this chunk
                // 1-8: many bytes were significant and this group is the last group
                // 9: all 8 bytes were significant and there is more data to come
                let extra = if len == value_len { 8 } else { 9 };
                buffer.put_u8(extra);
            }

            if remainder != 0 {
                buffer.extend_from_slice(&tag_value[len..value_len]);
                buffer.put_bytes(0, 8 - remainder);
                buffer.put_u8(remainder as u8);
            }
        }
    }

    /// Encodes the given bytes into a [`SparseValues`].
    pub fn encode_internal(&self, table_id: u32, tsid: u64, buffer: &mut Vec<u8>) -> Result<()> {
        buffer.extend_from_slice(&encode_series_prefix(table_id, tsid));
        Ok(())
    }

    /// Appends the reserved `(table_id, tsid)` prefix followed by ordered non-null raw tag values.
    ///
    /// Callers must pass non-null tags in the destination primary-key layout order.
    pub fn encode_raw<'a, I>(
        &self,
        table_id: u32,
        tsid: u64,
        ordered_tags: I,
        buffer: &mut Vec<u8>,
    ) -> Result<()>
    where
        I: IntoIterator<Item = (ColumnId, &'a [u8])>,
    {
        let max_end = buffer.len().saturating_add(MAX_SPARSE_KEY_BYTES);
        self.encode_internal(table_id, tsid, buffer)?;
        self.encode_raw_tags(ordered_tags.into_iter(), buffer, max_end);
        Ok(())
    }

    /// Decodes the reserved `(table_id, tsid)` prefix from a sparse primary key.
    pub fn decode_ids(&self, bytes: &[u8]) -> Result<(u32, u64)> {
        // Two column IDs, two non-null markers, a u32 table ID, and a u64 TSID.
        const INTERNAL_PREFIX_LEN: usize = 4 + 1 + 4 + 4 + 1 + 8;
        ensure!(
            bytes.len() >= INTERNAL_PREFIX_LEN,
            InvalidSparsePrimaryKeySnafu {
                reason: format!(
                    "internal prefix requires at least {INTERNAL_PREFIX_LEN} bytes, got {}",
                    bytes.len()
                ),
            }
        );

        let mut deserializer = Deserializer::new(bytes);

        let table_id_column = u32::deserialize(&mut deserializer).context(DeserializeFieldSnafu)?;
        ensure!(
            table_id_column == RESERVED_COLUMN_ID_TABLE_ID,
            InvalidSparsePrimaryKeySnafu {
                reason: format!(
                    "expected table id column {}, got {}",
                    RESERVED_COLUMN_ID_TABLE_ID, table_id_column
                ),
            }
        );
        let table_id = self.inner.table_id_field.deserialize(&mut deserializer)?;

        let tsid_column = u32::deserialize(&mut deserializer).context(DeserializeFieldSnafu)?;
        ensure!(
            tsid_column == RESERVED_COLUMN_ID_TSID,
            InvalidSparsePrimaryKeySnafu {
                reason: format!(
                    "expected tsid column {}, got {}",
                    RESERVED_COLUMN_ID_TSID, tsid_column
                ),
            }
        );
        let tsid = self.inner.tsid_field.deserialize(&mut deserializer)?;

        match (table_id, tsid) {
            (Value::UInt32(table_id), Value::UInt64(tsid)) => Ok((table_id, tsid)),
            (table_id, tsid) => InvalidSparsePrimaryKeySnafu {
                reason: format!(
                    "expected UInt32 table id and UInt64 tsid, got {table_id:?} and {tsid:?}"
                ),
            }
            .fail(),
        }
    }

    /// Decodes the given bytes into a [`SparseValues`].
    fn decode_sparse(&self, bytes: &[u8]) -> Result<SparseValues> {
        let mut values = SparseValues::with_capacity(16);
        let (table_id, tsid) = self.decode_ids(bytes)?;
        values.insert(RESERVED_COLUMN_ID_TABLE_ID, Value::UInt32(table_id));
        values.insert(RESERVED_COLUMN_ID_TSID, Value::UInt64(tsid));
        let mut remaining = &bytes[TAGS_START_OFFSET..];
        while !remaining.is_empty() {
            let id = remaining.first_chunk::<COLUMN_ID_ENCODE_SIZE>().context(
                InvalidSparsePrimaryKeySnafu {
                    reason: "truncated label column id",
                },
            )?;
            let column_id = u32::from_be_bytes(*id);
            ensure!(
                !ReservedColumnId::is_reserved(column_id),
                InvalidSparsePrimaryKeySnafu {
                    reason: "reserved column id in sparse labels"
                }
            );
            let encoded = &remaining[COLUMN_ID_ENCODE_SIZE..];
            let length =
                crate::row_converter::encoded_string_len(encoded).context(DeserializeFieldSnafu)?;
            let value = self
                .inner
                .label_field
                .deserialize(&mut Deserializer::new(&encoded[..length]))?;
            ensure!(
                values.get(&column_id).is_none(),
                InvalidSparsePrimaryKeySnafu {
                    reason: "duplicate column id in sparse key",
                }
            );
            values.insert(column_id, value);
            remaining = &encoded[length..];
        }
        Ok(values)
    }

    /// Decodes the reserved table ID from the key prefix.
    fn decode_leftmost(&self, bytes: &[u8]) -> Result<Option<Value>> {
        if bytes.is_empty() {
            return Ok(None);
        }
        self.decode_ids(bytes)
            .map(|(table_id, _)| Some(Value::UInt32(table_id)))
    }

    /// Returns the offset of the given column id in the given primary key.
    ///
    /// The pk must start with the table_id + tsid prefix written by
    /// `encode_internal`.
    ///
    /// # Panics
    ///
    /// Panics if `pk` is not a well-formed sparse primary key produced by
    /// this codec (e.g. truncated or otherwise malformed bytes).
    pub fn has_column(
        &self,
        pk: &[u8],
        cache: &mut SparseOffsetsCache,
        column_id: ColumnId,
    ) -> Option<usize> {
        // Decoding is lazy: on each call we only advance the cache's cursor as
        // far as needed to answer the query. A column that has already been
        // seen returns immediately; a column we haven't reached yet causes the
        // parser to resume from `cache.cursor` and stop as soon as the column
        // is located. Once the cursor walks off the end (or hits an unknown
        // column id) the cache is marked finished, so subsequent misses are
        // O(1).
        // table_id and tsid are at fixed offsets.
        match column_id {
            RESERVED_COLUMN_ID_TABLE_ID => return Some(TABLE_ID_VALUE_OFFSET),
            RESERVED_COLUMN_ID_TSID => return Some(TSID_VALUE_OFFSET),
            _ => {}
        }

        if let Some(offset) = cache.get(column_id) {
            return Some(offset);
        }
        if cache.finished {
            return None;
        }

        let mut deserializer = Deserializer::new(pk);
        deserializer.advance(cache.cursor);
        let mut offset = cache.cursor;
        while deserializer.has_remaining() {
            let col = u32::deserialize(&mut deserializer).unwrap();
            offset += COLUMN_ID_ENCODE_SIZE;
            let value_offset = offset;
            cache.insert(col, value_offset);
            let Some(field) = self.get_field(col) else {
                cache.finished = true;
                cache.cursor = offset;
                return None;
            };

            let skip = field.skip_deserialize(pk, &mut deserializer).unwrap();
            offset += skip;
            cache.cursor = offset;
            if col == column_id {
                return Some(value_offset);
            }
        }

        cache.finished = true;
        None
    }

    /// Decode value at `offset` in `pk`.
    pub fn decode_value_at(&self, pk: &[u8], offset: usize, column_id: ColumnId) -> Result<Value> {
        let mut deserializer = Deserializer::new(pk);
        deserializer.advance(offset);
        // Safety: checked by `has_column`
        let field = self.get_field(column_id).unwrap();
        field.deserialize(&mut deserializer)
    }

    /// Returns the encoded bytes of the given `column_id` in `pk`.
    ///
    /// Returns `Ok(None)` if the `column_id` is missing in `pk`.
    pub fn encoded_value_for_column<'a>(
        &self,
        pk: &'a [u8],
        cache: &mut SparseOffsetsCache,
        column_id: ColumnId,
    ) -> Result<Option<&'a [u8]>> {
        let Some(offset) = self.has_column(pk, cache, column_id) else {
            return Ok(None);
        };

        let Some(field) = self.get_field(column_id) else {
            return Ok(None);
        };

        let mut deserializer = Deserializer::new(pk);
        deserializer.advance(offset);
        let len = field.skip_deserialize(pk, &mut deserializer)?;
        Ok(Some(&pk[offset..offset + len]))
    }
}

impl PrimaryKeyCodec for SparsePrimaryKeyCodec {
    fn encode_key_value(&self, key_value: &KeyValue, buffer: &mut Vec<u8>) -> Result<()> {
        let fields = self
            .inner
            .fields
            .as_ref()
            .context(UnsupportedOperationSnafu {
                err_msg: "raw row encoding requires primary key metadata",
            })?;
        self.encode_to_vec(
            fields.iter().map(|f| f.0).zip(key_value.primary_keys()),
            buffer,
        )
    }

    fn encode_values(&self, values: &[(ColumnId, Value)], buffer: &mut Vec<u8>) -> Result<()> {
        self.encode_to_vec(values.iter().map(|v| (v.0, v.1.as_value_ref())), buffer)
    }

    fn encode_value_refs(
        &self,
        values: &[(ColumnId, ValueRef)],
        buffer: &mut Vec<u8>,
    ) -> Result<()> {
        self.encode_to_vec(values.iter().map(|v| (v.0, v.1.clone())), buffer)
    }

    fn estimated_size(&self) -> Option<usize> {
        None
    }

    fn num_fields(&self) -> Option<usize> {
        None
    }

    fn encoding(&self) -> PrimaryKeyEncoding {
        PrimaryKeyEncoding::Sparse
    }

    fn primary_key_filter(
        &self,
        metadata: &RegionMetadataRef,
        filters: Arc<Vec<SimpleFilterEvaluator>>,
    ) -> Box<dyn PrimaryKeyFilter> {
        Box::new(SparsePrimaryKeyFilter::new(
            metadata.clone(),
            filters,
            self.clone(),
        ))
    }

    fn decode(&self, bytes: &[u8]) -> Result<CompositeValues> {
        Ok(CompositeValues::Sparse(self.decode_sparse(bytes)?))
    }

    fn decode_leftmost(&self, bytes: &[u8]) -> Result<Option<Value>> {
        self.decode_leftmost(bytes)
    }
}

fn validate_prefix(pk: &[u8]) -> Result<()> {
    ensure!(
        pk.len() >= TAGS_START_OFFSET
            && pk[..COLUMN_ID_ENCODE_SIZE] == RESERVED_COLUMN_ID_TABLE_ID.to_be_bytes()
            && pk[TSID_VALUE_OFFSET - COLUMN_ID_ENCODE_SIZE..TSID_VALUE_OFFSET]
                == RESERVED_COLUMN_ID_TSID.to_be_bytes()
            && pk[TABLE_ID_VALUE_OFFSET] == 1
            && pk[TSID_VALUE_OFFSET] == 1,
        InvalidSparsePrimaryKeySnafu {
            reason: "invalid table_id/tsid prefix"
        }
    );
    Ok(())
}

/// Deterministic 64-bit hash generator for `__tsid` from sorted tag pairs.
#[derive(Default)]
pub struct TsidGenerator {
    hasher: FxHasher,
}

impl TsidGenerator {
    /// Computes the metric TSID from non-null tags sorted by name, retaining empty values.
    pub fn from_sorted_tags<'a>(tags: impl Iterator<Item = (&'a str, &'a str)> + Clone) -> u64 {
        let mut names = Self::default();
        for (name, _) in tags.clone() {
            names.write_str(name);
        }
        let mut values = Self::new(names.finish());
        for (_, value) in tags {
            values.write_str(value);
        }
        values.finish()
    }

    /// Creates a [`TsidGenerator`] seeded with a precomputed label-name hash.
    pub fn new(label_name_hash: u64) -> Self {
        let mut hasher = FxHasher::default();
        hasher.write_u64(label_name_hash);
        Self { hasher }
    }

    /// Writes a label name or value into the TSID hash stream.
    pub fn write_str(&mut self, value: &str) {
        self.hasher.write(value.as_bytes());
        self.hasher.write_u8(0xff);
    }

    /// Returns the finished 64-bit TSID hash.
    pub fn finish(&mut self) -> u64 {
        self.hasher.finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::SemanticType;
    use common_query::prelude::{greptime_timestamp, greptime_value};
    use common_time::Timestamp;
    use common_time::timestamp::TimeUnit;
    use datatypes::schema::ColumnSchema;
    use datatypes::value::{OrderedFloat, Value};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
    };
    use store_api::storage::{ColumnId, RegionId};

    use super::*;

    fn test_region_metadata() -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    ConcreteDataType::uint32_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::table_id(),
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    DATA_SCHEMA_TSID_COLUMN_NAME,
                    ConcreteDataType::uint64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::tsid(),
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("pod", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "namespace",
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "container",
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 3,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "pod_name",
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 4,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "pod_ip",
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 5,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    greptime_value(),
                    ConcreteDataType::float64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Field,
                column_id: 6,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    greptime_timestamp(),
                    ConcreteDataType::timestamp_nanosecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 7,
            })
            .primary_key(vec![
                ReservedColumnId::table_id(),
                ReservedColumnId::tsid(),
                1,
                2,
                3,
                4,
                5,
            ]);
        let metadata = builder.build().unwrap();
        Arc::new(metadata)
    }

    #[test]
    fn test_sparse_value_new_and_get_or_null() {
        let mut sparse_value = SparseValues::new();
        sparse_value.insert(1, Value::Int32(42));

        assert_eq!(sparse_value.get_or_null(1), &Value::Int32(42));
        assert_eq!(sparse_value.get_or_null(2), &Value::Null);
    }

    #[test]
    fn test_sparse_value_insert() {
        let mut sparse_value = SparseValues::new();
        sparse_value.insert(1, Value::Int32(42));

        assert_eq!(sparse_value.get_or_null(1), &Value::Int32(42));
    }

    fn test_row() -> Vec<(ColumnId, ValueRef<'static>)> {
        vec![
            (RESERVED_COLUMN_ID_TABLE_ID, ValueRef::UInt32(42)),
            (
                RESERVED_COLUMN_ID_TSID,
                ValueRef::UInt64(123843349035232323),
            ),
            // label: pod
            (1, ValueRef::String("greptime-frontend-6989d9899-22222")),
            // label: namespace
            (2, ValueRef::String("greptime-cluster")),
            // label: container
            (3, ValueRef::String("greptime-frontend-6989d9899-22222")),
            // label: pod_name
            (4, ValueRef::String("greptime-frontend-6989d9899-22222")),
            // label: pod_ip
            (5, ValueRef::String("10.10.10.10")),
            // field: greptime_value
            (6, ValueRef::Float64(OrderedFloat(1.0))),
            // field: greptime_timestamp
            (
                7,
                ValueRef::Timestamp(Timestamp::new(1618876800000000000, TimeUnit::Nanosecond)),
            ),
        ]
    }

    #[test]
    fn test_encode_by_short_cuts() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::new(&region_metadata);
        let mut buffer = Vec::new();
        let internal_columns = [
            (RESERVED_COLUMN_ID_TABLE_ID, ValueRef::UInt32(1024)),
            (RESERVED_COLUMN_ID_TSID, ValueRef::UInt64(42)),
        ];
        let tags = [
            (1, "greptime-frontend-6989d9899-22222"),
            (2, "greptime-cluster"),
            (3, "greptime-frontend-6989d9899-22222"),
            (4, "greptime-frontend-6989d9899-22222"),
            (5, "10.10.10.10"),
        ];
        codec
            .encode_to_vec(internal_columns.into_iter(), &mut buffer)
            .unwrap();
        codec
            .encode_to_vec(
                tags.iter()
                    .map(|(col_id, tag_value)| (*col_id, ValueRef::String(tag_value))),
                &mut buffer,
            )
            .unwrap();

        let mut buffer_by_raw_encoding = Vec::new();
        codec
            .encode_internal(1024, 42, &mut buffer_by_raw_encoding)
            .unwrap();
        let tags: Vec<_> = tags
            .into_iter()
            .map(|(col_id, tag_value)| (col_id, tag_value.as_bytes()))
            .collect();
        codec
            .encode_raw_tag_value(
                tags.iter().map(|(c, b)| (*c, *b)),
                &mut buffer_by_raw_encoding,
            )
            .unwrap();
        assert_eq!(buffer, buffer_by_raw_encoding);
    }

    #[test]
    fn raw_encoding_matches_serde_at_chunk_boundaries() {
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut actual = Vec::new();
        for len in [0, 7, 8, 9, 15, 16, 17, 1024] {
            let label = "x".repeat(len);
            let mut expected = Vec::new();
            codec.encode_internal(42, 7, &mut expected).unwrap();
            codec
                .encode_to_vec([(1, ValueRef::String(&label))].into_iter(), &mut expected)
                .unwrap();
            actual.clear();
            codec
                .encode_raw(42, 7, [(1, label.as_bytes())], &mut actual)
                .unwrap();
            assert_eq!(actual, expected, "label length {len}");
        }

        let mut appended = b"prefix".to_vec();
        let mut expected = b"prefix".to_vec();
        let utf8_label = "1234567🦀_multi_chunk";
        codec
            .encode_to_vec(
                [
                    (RESERVED_COLUMN_ID_TABLE_ID, ValueRef::UInt32(99)),
                    (RESERVED_COLUMN_ID_TSID, ValueRef::UInt64(1234)),
                    (2, ValueRef::String("")),
                    (5, ValueRef::String(utf8_label)),
                ]
                .into_iter(),
                &mut expected,
            )
            .unwrap();
        codec
            .encode_raw(
                99,
                1234,
                [(2, b"".as_slice()), (5, utf8_label.as_bytes())],
                &mut appended,
            )
            .unwrap();
        assert_eq!(appended, expected);
    }

    #[test]
    fn sparse_encoding_stops_at_the_key_size_limit() {
        let codec = SparsePrimaryKeyCodec::schemaless();
        let large_label = "x".repeat((MAX_SPARSE_KEY_BYTES - TAGS_START_OFFSET - 6) / 9 * 8);
        let labels = [(1, large_label.as_str()), (2, "suffix")];

        let mut raw = Vec::new();
        codec
            .encode_raw(
                42,
                7,
                labels.map(|(id, value)| (id, value.as_bytes())),
                &mut raw,
            )
            .unwrap();
        assert_eq!(MAX_SPARSE_KEY_BYTES, raw.len());
        assert_eq!(
            sparse_key_size(labels.into_iter().map(|(_, v)| v)),
            (raw.len(), 1)
        );

        let mut typed = Vec::new();
        codec.encode_internal(42, 7, &mut typed).unwrap();
        codec
            .encode_to_vec(
                labels
                    .map(|(id, value)| (id, ValueRef::String(value)))
                    .into_iter(),
                &mut typed,
            )
            .unwrap();
        assert_eq!(raw, typed);
        let decoded = codec.decode_sparse(&raw).unwrap();
        assert_eq!(codec.decode_ids(&raw).unwrap(), (42, 7));
        assert!(decoded.get(&1).is_some());
        assert!(decoded.get(&2).is_none());

        let mut skipped = Vec::new();
        codec
            .encode_raw(
                42,
                7,
                [
                    (3, b"first".as_slice()),
                    (1, large_label.as_bytes()),
                    (2, b"suffix"),
                ],
                &mut skipped,
            )
            .unwrap();
        assert_eq!(
            sparse_key_size(["first", large_label.as_str(), "suffix"].into_iter()),
            (skipped.len(), 1)
        );
        let decoded = codec.decode_sparse(&skipped).unwrap();
        assert!(decoded.get(&3).is_some());
        assert!(decoded.get(&1).is_none());
        assert!(decoded.get(&2).is_none());
    }

    #[test]
    fn test_encode_to_vec() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::new(&region_metadata);
        let mut buffer = Vec::new();

        let row = test_row();
        codec.encode_to_vec(row.into_iter(), &mut buffer).unwrap();
        assert!(!buffer.is_empty());
        let sparse_value = codec.decode_sparse(&buffer).unwrap();
        assert_eq!(
            sparse_value.get_or_null(RESERVED_COLUMN_ID_TABLE_ID),
            &Value::UInt32(42)
        );
        assert_eq!(
            sparse_value.get_or_null(1),
            &Value::String("greptime-frontend-6989d9899-22222".into())
        );
        assert_eq!(
            sparse_value.get_or_null(2),
            &Value::String("greptime-cluster".into())
        );
        assert_eq!(
            sparse_value.get_or_null(3),
            &Value::String("greptime-frontend-6989d9899-22222".into())
        );
        assert_eq!(
            sparse_value.get_or_null(4),
            &Value::String("greptime-frontend-6989d9899-22222".into())
        );
        assert_eq!(
            sparse_value.get_or_null(5),
            &Value::String("10.10.10.10".into())
        );
    }

    #[test]
    fn test_decode_leftmost() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::new(&region_metadata);
        let mut buffer = Vec::new();
        let row = test_row();
        codec.encode_to_vec(row.into_iter(), &mut buffer).unwrap();
        assert!(!buffer.is_empty());
        let result = codec.decode_leftmost(&buffer).unwrap().unwrap();
        assert_eq!(result, Value::UInt32(42));
        assert_eq!(codec.decode_leftmost(&[]).unwrap(), None);
        assert!(
            codec
                .decode_leftmost(&buffer[..TAGS_START_OFFSET - 1])
                .is_err()
        );
    }

    #[test]
    fn test_decode_ids() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::new(&region_metadata);
        let mut buffer = Vec::new();
        codec.encode_internal(42, 100, &mut buffer).unwrap();

        assert_eq!((42, 100), codec.decode_ids(&buffer).unwrap());

        let mut invalid = buffer.clone();
        invalid[0..4].copy_from_slice(&1_u32.to_be_bytes());
        assert!(codec.decode_ids(&invalid).is_err());
        assert!(codec.decode_ids(&buffer[..buffer.len() - 1]).is_err());
    }

    #[test]
    fn test_sparse_validator_matches_decoder() {
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut validator = SparsePrimaryKeyValidator::default();
        let mut prefix = Vec::new();
        codec.encode_internal(0, 0, &mut prefix).unwrap();
        let mut cases = vec![prefix.clone()];
        let mut max_prefix = Vec::new();
        codec
            .encode_internal(u32::MAX, u64::MAX, &mut max_prefix)
            .unwrap();
        cases.push(max_prefix);

        for label in ["", "a", "12345678", "123456789", "1234567🦀末尾", "日本語"]
            .into_iter()
            .map(String::from)
            .chain([
                "a".repeat(128),
                format!("{}🦀", "a".repeat(127)),
                format!("🦀{}", "a".repeat(127)),
            ])
        {
            let mut key = prefix.clone();
            codec
                .encode_raw_tag_value([(37, label.as_bytes())].into_iter(), &mut key)
                .unwrap();
            assert!(validator.validate(&key).is_ok());
            cases.push(key);
        }

        // Null labels, unknown IDs and arbitrary label order are accepted by the decoder.
        let mut labels = prefix.clone();
        labels.extend_from_slice(&12_u32.to_be_bytes());
        labels.push(0);
        codec
            .encode_raw_tag_value(
                [(999, b"unknown".as_slice()), (0, b"first".as_slice())].into_iter(),
                &mut labels,
            )
            .unwrap();
        assert!(validator.validate(&labels).is_ok());
        cases.push(labels.clone());

        // Padding outside the significant bytes has never been required to be zero.
        let mut padded = cases[3].clone();
        let padding_offset = padded.len() - 2;
        padded[padding_offset] = 0xff;
        assert!(codec.decode(&padded).is_ok());
        assert!(validator.validate(&padded).is_ok());
        cases.push(padded);

        for id in [
            12,
            RESERVED_COLUMN_ID_TABLE_ID,
            RESERVED_COLUMN_ID_TSID,
            u32::MAX,
        ] {
            let mut invalid = labels.clone();
            invalid.extend_from_slice(&id.to_be_bytes());
            invalid.push(0);
            assert!(codec.decode(&invalid).is_err());
            assert!(validator.validate(&invalid).is_err());
            cases.push(invalid);
        }
        for label in [
            b"\xff".as_slice(),
            b"\xc0\xaf",
            b"\xed\xa0\x80",
            b"1234567\xf4\x90\x80\x80",
        ] {
            let mut invalid = prefix.clone();
            codec
                .encode_raw_tag_value([(37, label)].into_iter(), &mut invalid)
                .unwrap();
            assert!(codec.decode(&invalid).is_err());
            assert!(validator.validate(&invalid).is_err());
            cases.push(invalid);
        }

        // Reuse the same scratch state across successes and failures, including every
        // truncation and byte substitution in this corpus of framing and UTF-8 boundaries.
        let mut compare = |bytes: &[u8]| {
            assert_eq!(
                validator.validate(bytes).is_ok(),
                codec.decode(bytes).is_ok(),
                "{bytes:02x?}"
            );
        };
        for key in cases {
            compare(&key);
            for end in 0..key.len() {
                compare(&key[..end]);
            }
            for offset in 0..key.len() {
                let mut mutated = key.clone();
                for byte in 0..=u8::MAX {
                    mutated[offset] = byte;
                    compare(&mutated);
                }
            }
        }
    }

    #[test]
    fn test_sparse_validator_reuses_state_for_unordered_columns() {
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut validator = SparsePrimaryKeyValidator::default();
        for num_tags in [512, 32, 1] {
            let mut key = Vec::new();
            codec.encode_internal(0, 0, &mut key).unwrap();
            codec
                .encode_raw_tag_value(
                    (0..num_tags).map(|index| (index * 17 % num_tags, "1234567🦀".as_bytes())),
                    &mut key,
                )
                .unwrap();
            assert!(validator.validate(&key).is_ok());

            let mut duplicate = key.clone();
            duplicate.extend_from_slice(&0_u32.to_be_bytes());
            duplicate.push(0);
            assert!(validator.validate(&duplicate).is_err());
            assert!(validator.validate(&key).is_ok());
        }
    }

    /// Series discovery looks a key up by re-encoding its labels in name order, so a key that
    /// carries them in another order names a series no reader reaches.
    #[test]
    fn test_name_order_walk() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut validator = SparsePrimaryKeyValidator::default();
        let key = |labels: [(u32, &str); 2]| {
            let mut key = Vec::new();
            codec.encode_internal(1, 7, &mut key).unwrap();
            codec
                .encode_raw_tag_value(
                    labels.iter().map(|(id, value)| (*id, value.as_bytes())),
                    &mut key,
                )
                .unwrap();
            key
        };

        // `container` (3) sorts before `namespace` (2).
        validator
            .validate_name_order(&key([(3, "ctr"), (2, "default")]), &region_metadata)
            .expect("labels in name order are accepted");
        let error = validator
            .validate_name_order(&key([(2, "default"), (3, "ctr")]), &region_metadata)
            .expect_err("labels out of name order must be rejected");
        assert!(
            error.to_string().contains("label-name order"),
            "unexpected err: {error}"
        );
        // A key with one label is ordered by definition.
        let mut single = Vec::new();
        codec.encode_internal(1, 7, &mut single).unwrap();
        codec
            .encode_raw_tag_value([(2, "default".as_bytes())].into_iter(), &mut single)
            .unwrap();
        validator
            .validate_name_order(&single, &region_metadata)
            .expect("a single label is ordered");
    }

    /// A key is written into one region, whose metadata is the authority for its labels: a label
    /// the region does not declare can never be resolved back to a series.
    #[test]
    fn test_name_order_rejects_undeclared_label() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut validator = SparsePrimaryKeyValidator::default();
        for undeclared in [
            // An undeclared label after a declared one.
            vec![(2, "default"), (99, "extra")],
            // An undeclared label between two declared ones.
            vec![(2, "default"), (99, "extra"), (3, "ctr")],
        ] {
            let mut key = Vec::new();
            codec.encode_internal(1, 7, &mut key).unwrap();
            codec
                .encode_raw_tag_value(
                    undeclared.iter().map(|(id, value)| (*id, value.as_bytes())),
                    &mut key,
                )
                .unwrap();
            let error = validator
                .validate_name_order(&key, &region_metadata)
                .expect_err("an undeclared label must be rejected");
            assert!(
                error.to_string().contains("does not declare"),
                "unexpected err: {error}"
            );
        }
    }

    #[test]
    fn test_has_column() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::new(&region_metadata);
        let mut buffer = Vec::new();
        let row = test_row();
        codec.encode_to_vec(row.into_iter(), &mut buffer).unwrap();
        assert!(!buffer.is_empty());

        let mut offsets_map = SparseOffsetsCache::new();
        for column_id in [
            RESERVED_COLUMN_ID_TABLE_ID,
            RESERVED_COLUMN_ID_TSID,
            1,
            2,
            3,
            4,
            5,
        ] {
            let offset = codec.has_column(&buffer, &mut offsets_map, column_id);
            assert!(offset.is_some());
        }

        let offset = codec.has_column(&buffer, &mut offsets_map, 6);
        assert!(offset.is_none());
    }

    #[test]
    fn test_has_column_lazy_resume() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::new(&region_metadata);
        let mut buffer = Vec::new();
        codec
            .encode_to_vec(test_row().into_iter(), &mut buffer)
            .unwrap();

        let mut cache = SparseOffsetsCache::new();
        // Look up an early column: only a prefix of tags is decoded.
        assert!(codec.has_column(&buffer, &mut cache, 1).is_some());
        assert!(!cache.finished);
        assert!(cache.contains(1));
        assert!(!cache.contains(5));

        // A later column resumes from the cursor.
        assert!(codec.has_column(&buffer, &mut cache, 5).is_some());
        assert!(cache.contains(5));

        // An earlier column that was already cached still resolves.
        assert!(codec.has_column(&buffer, &mut cache, 2).is_some());

        // A non-existent column walks off the end and marks the cache finished.
        assert!(codec.has_column(&buffer, &mut cache, 999).is_none());
        assert!(cache.finished);
        // Further misses are O(1).
        assert!(codec.has_column(&buffer, &mut cache, 998).is_none());
    }

    #[test]
    fn test_decode_value_at() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::new(&region_metadata);
        let mut buffer = Vec::new();
        let row = test_row();
        codec.encode_to_vec(row.into_iter(), &mut buffer).unwrap();
        assert!(!buffer.is_empty());

        let row = test_row();
        let mut offsets_map = SparseOffsetsCache::new();
        for column_id in [
            RESERVED_COLUMN_ID_TABLE_ID,
            RESERVED_COLUMN_ID_TSID,
            1,
            2,
            3,
            4,
            5,
        ] {
            let offset = codec
                .has_column(&buffer, &mut offsets_map, column_id)
                .unwrap();
            let value = codec.decode_value_at(&buffer, offset, column_id).unwrap();
            let expected_value = row
                .iter()
                .find(|(id, _)| *id == column_id)
                .unwrap()
                .1
                .clone();
            assert_eq!(value.as_value_ref(), expected_value);
        }
    }

    #[test]
    fn test_encoded_value_for_column() {
        let region_metadata = test_region_metadata();
        let codec = SparsePrimaryKeyCodec::new(&region_metadata);
        let mut buffer = Vec::new();
        let row = test_row();
        codec
            .encode_to_vec(row.clone().into_iter(), &mut buffer)
            .unwrap();
        assert!(!buffer.is_empty());

        let mut offsets_map = SparseOffsetsCache::new();
        for column_id in [
            RESERVED_COLUMN_ID_TABLE_ID,
            RESERVED_COLUMN_ID_TSID,
            1,
            2,
            3,
            4,
            5,
        ] {
            let encoded_value = codec
                .encoded_value_for_column(&buffer, &mut offsets_map, column_id)
                .unwrap()
                .unwrap();
            let expected_value = row
                .iter()
                .find(|(id, _)| *id == column_id)
                .unwrap()
                .1
                .clone();
            let data_type = match column_id {
                RESERVED_COLUMN_ID_TABLE_ID => ConcreteDataType::uint32_datatype(),
                RESERVED_COLUMN_ID_TSID => ConcreteDataType::uint64_datatype(),
                _ => ConcreteDataType::string_datatype(),
            };
            let field = SortField::new(data_type);
            let mut expected_encoded = Vec::new();
            let mut serializer = Serializer::new(&mut expected_encoded);
            field.serialize(&mut serializer, &expected_value).unwrap();
            assert_eq!(encoded_value, expected_encoded.as_slice());
        }

        for column_id in [6_u32, 7_u32, 999_u32] {
            let encoded_value = codec
                .encoded_value_for_column(&buffer, &mut offsets_map, column_id)
                .unwrap();
            assert!(encoded_value.is_none());
        }
    }
}
