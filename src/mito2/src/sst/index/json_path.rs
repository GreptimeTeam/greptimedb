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

#[cfg(test)]
use std::collections::{HashMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
#[cfg(test)]
use std::sync::Arc;

use arrow_schema::DataType;
use common_query::json_get::{self, JsonPathSegment};
use datafusion_expr::expr::BinaryExpr;
use datafusion_expr::{Expr, Operator};
use datatypes::arrow::array::{
    Array, BinaryArray, BinaryViewArray, DictionaryArray, LargeBinaryArray, StructArray,
};
use datatypes::arrow::datatypes::UInt32Type;
use datatypes::data_type::DataType as _;
use datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME;
use datatypes::vectors::json::remainder_shape;
use index::json_path::{AbandonReason, Builder, Edge};
use parquet::variant::{Variant, VariantMetadata, VariantType};
use store_api::metadata::RegionMetadata;

const MAX_PATH_DEPTH: usize = 128;
#[cfg(test)]
const MAX_ROW_TERMS: usize = 65_536;
const MAX_ROW_TERM_BYTES: usize = 4 * 1024 * 1024;
const MAX_ROW_VISITS: usize = 1_000_000;
const VARIANT_METADATA_FIELD: &str = "metadata";
const VARIANT_VALUE_FIELD: &str = "value";

/// The least memory one column's path index may retain.
const MIN_PATH_INDEX_BUDGET: usize = 1024 * 1024;

fn append_key(path: &mut Vec<u8>, segment: &str) -> Option<()> {
    let len = u64::try_from(segment.len()).ok()?;
    if path.len().checked_add(9)?.checked_add(segment.len())? > MAX_ROW_TERM_BYTES {
        return None;
    }
    path.push(0);
    path.extend_from_slice(&len.to_le_bytes());
    path.extend_from_slice(segment.as_bytes());
    Some(())
}

fn append_array(path: &mut Vec<u8>) -> Option<()> {
    if path.len() >= MAX_ROW_TERM_BYTES {
        return None;
    }
    path.push(1);
    Some(())
}

fn binary_value(array: &dyn Array, row: usize) -> Option<&[u8]> {
    if array.is_null(row) {
        return None;
    }
    if let Some(array) = array.as_any().downcast_ref::<BinaryArray>() {
        Some(array.value(row))
    } else if let Some(array) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        Some(array.value(row))
    } else {
        array
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .map(|array| array.value(row))
    }
}

/// The remainder column of a JSON2 root, which must carry exactly one such field.
fn remainder_root(root: &StructArray) -> Option<&StructArray> {
    let mut remainders = root
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name() == JSON2_REMAINDER_FIELD_NAME);
    let (index, field) = remainders.next()?;
    if remainders.next().is_some() || field.try_extension_type::<VariantType>().is_err() {
        return None;
    }
    let remainder = root.column(index).as_any().downcast_ref::<StructArray>()?;
    (remainder.fields().len() == 2).then_some(remainder)
}

/// Key of the Puffin blob holding the dedicated JSON path index of one column.
///
/// The name comes from the index format, which also carries its version, so the writer and
/// the reader never name the blob differently.
pub(crate) fn blob_key(column_id: u32) -> String {
    index::json_path::blob_name(column_id)
}

/// The dedicated JSON path index of one column while its blob is built.
pub(crate) struct PathIndexBuilder {
    builder: Builder,
}

impl PathIndexBuilder {
    /// `budget` bounds the memory the index may retain, `None` leaves it unbounded like the
    /// other index creators of the file.
    ///
    /// Every column keeps at least [`MIN_PATH_INDEX_BUDGET`]: the bookkeeping of a build
    /// alone exceeds a threshold meant for one row of a sparse sorter, and an abandoned
    /// column costs the file every path it would have pruned. `None` is returned only when
    /// the index cannot start at all.
    pub(crate) fn new(column_id: u32, granularity: u32, budget: Option<usize>) -> Option<Self> {
        let budget = budget.map_or(usize::MAX, |budget| budget.max(MIN_PATH_INDEX_BUDGET));
        let builder = Builder::new(column_id, granularity, budget)?;
        Some(Self { builder })
    }

    /// Registers the paths of one row and advances the row count, which keeps the segment
    /// numbers of empty, object-free and null rows.
    ///
    /// `None` means the row is unknown or the budget is spent: the caller must then give up
    /// the whole column, because none of its absent paths is provable any more.
    pub(crate) fn push_row(&mut self, root: &StructArray, row: usize) -> Option<()> {
        if row >= root.len() {
            return None;
        }
        // The writer produced these bytes, but parquet-variant 59.2 panics on a truncated or
        // shredded remainder even while reading the root and the value header: its only
        // fallible parsing validates the whole value recursively. Unwind the shallow walk
        // instead of revalidating every row; this is not a guard against stack exhaustion.
        let registered = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let remainder = remainder_root(root)?;
            if root.is_null(row) || remainder.is_null(row) {
                return Some(());
            }
            let metadata = binary_value(remainder.column_by_name("metadata")?.as_ref(), row)?;
            let value = binary_value(remainder.column_by_name("value")?.as_ref(), row)?;
            if metadata.is_empty() || value.is_empty() {
                return None;
            }
            let variant = Variant::new(metadata, value);
            if !matches!(&variant, Variant::Object(_)) {
                return None;
            }
            let mut visits = 0;
            register_value(variant, 0, 0, &mut visits, &mut self.builder)
        }))
        .ok()?;
        registered?;
        self.builder.finish_row().then_some(())
    }

    pub(crate) fn push_rows(&mut self, root: &StructArray, rows: usize) -> (bool, PathTermsStats) {
        let mut stats = PathTermsStats {
            rows,
            ..Default::default()
        };
        if root.len() != rows || remainder_root(root).is_none() {
            return (false, stats);
        }
        let Some(mut batch) = ShapeBatch::new(root) else {
            let complete = (0..rows).all(|row| {
                stats.consumed_rows += 1;
                if self.push_row(root, row).is_some() {
                    stats.fallback_rows += 1;
                    true
                } else {
                    stats.unknown_rows += 1;
                    false
                }
            });
            return (complete, stats);
        };
        let complete = (0..rows).all(|row| batch.push_row(self, row));
        stats += batch.stats;
        (complete, stats)
    }

    /// Returns the serialized index. Without it the caller writes no blob and publishes
    /// nothing for this column.
    pub(crate) fn finish(self) -> Option<Vec<u8>> {
        self.builder.finish()
    }

    /// Returns the memory the index retains.
    pub(crate) fn memory_usage(&self) -> usize {
        self.builder.memory_usage()
    }

    /// Returns why the index gave up, when it did.
    pub(crate) fn abandoned(&self) -> Option<AbandonReason> {
        self.builder.abandoned()
    }
}

#[cfg(test)]
impl PathIndexBuilder {
    /// Wraps a builder whose budget only covers its build state, so that it can only give up
    /// while serializing.
    pub(crate) fn from_builder(builder: Builder) -> Self {
        Self { builder }
    }
}

/// Registers the object keys and array elements below `node` as the walk reaches them, so a
/// row never builds a full path.
fn register_value(
    value: Variant<'_, '_>,
    node: u32,
    depth: usize,
    visits: &mut usize,
    builder: &mut Builder,
) -> Option<()> {
    if depth > MAX_PATH_DEPTH {
        return None;
    }
    *visits = visits.checked_add(1)?;
    if *visits > MAX_ROW_VISITS {
        return None;
    }
    match value {
        Variant::Object(object) => {
            for (name, child) in object.iter() {
                let child_node = builder.child(node, Edge::Field(name))?;
                register_value(child, child_node, depth + 1, visits, builder)?;
            }
        }
        Variant::List(list) => {
            if list.is_empty() {
                return Some(());
            }
            let element = builder.child(node, Edge::ArrayElement)?;
            for child in list.iter() {
                register_value(child, element, depth + 1, visits, builder)?;
            }
        }
        _ => {}
    }
    Some(())
}

/// The encoded-term reference the tests compare a written blob against; the writer
/// registers nodes instead of paths.
#[cfg(test)]
fn record_term(path: &[u8], terms: &mut HashSet<Vec<u8>>, bytes: &mut usize) -> Option<()> {
    if !terms.contains(path) {
        if terms.len() >= MAX_ROW_TERMS {
            return None;
        }
        *bytes = bytes.checked_add(path.len())?;
        if *bytes > MAX_ROW_TERM_BYTES {
            return None;
        }
        terms.insert(path.to_vec());
    }
    Some(())
}

#[cfg(test)]
fn value_terms(
    value: Variant<'_, '_>,
    path: &mut Vec<u8>,
    depth: usize,
    terms: &mut HashSet<Vec<u8>>,
    bytes: &mut usize,
    visits: &mut usize,
) -> Option<()> {
    if depth > MAX_PATH_DEPTH {
        return None;
    }
    *visits = visits.checked_add(1)?;
    if *visits > MAX_ROW_VISITS {
        return None;
    }
    match value {
        Variant::Object(object) => {
            for (name, child) in object.iter() {
                let len = path.len();
                append_key(path, name)?;
                record_term(path, terms, bytes)?;
                value_terms(child, path, depth + 1, terms, bytes, visits)?;
                path.truncate(len);
            }
        }
        Variant::List(list) => {
            if list.is_empty() {
                return Some(());
            }
            let len = path.len();
            append_array(path)?;
            record_term(path, terms, bytes)?;
            for child in list.iter() {
                value_terms(child, path, depth + 1, terms, bytes, visits)?;
            }
            path.truncate(len);
        }
        _ => {}
    }
    Some(())
}

#[cfg(test)]
fn walk_remainder(metadata: &[u8], value: &[u8]) -> Option<HashSet<Vec<u8>>> {
    let value = Variant::new(metadata, value);
    if !matches!(&value, Variant::Object(_)) {
        return None;
    }
    let mut terms = HashSet::new();
    let mut bytes = 0;
    let mut visits = 0;
    value_terms(
        value,
        &mut Vec::new(),
        0,
        &mut terms,
        &mut bytes,
        &mut visits,
    )?;
    Some(terms)
}

/// The encoded terms of one JSON2 remainder row, which the tests compare a written blob
/// against. Empty or SQL-null rows yield no terms; `None` means unknown, not absent.
#[cfg(test)]
pub(crate) fn row_terms(root: &StructArray, row: usize) -> Option<HashSet<Vec<u8>>> {
    if row >= root.len() {
        return None;
    }
    let remainder = remainder_root(root)?;
    let metadata = remainder.column_by_name("metadata")?;
    let value = remainder.column_by_name("value")?;
    if root.is_null(row) || remainder.is_null(row) {
        return Some(HashSet::new());
    }
    let metadata = binary_value(metadata.as_ref(), row)?;
    let value = binary_value(value.as_ref(), row)?;
    if metadata.is_empty() || value.is_empty() {
        return None;
    }
    // The writer produced these bytes, and parquet-variant 59.2 only exposes fallible
    // parsing with full recursive validation. Unwind the pure shallow walk instead of
    // revalidating every row; this is not a guard against stack exhaustion.
    std::panic::catch_unwind(move || walk_remainder(metadata, value)).ok()?
}

/// Path terms of one row: its object keys and array prefixes, encoded as callers consume them.
#[cfg(test)]
pub(crate) type PathTerms = HashSet<Vec<u8>>;

/// The unshredded two-part Variant remainder of a JSON2 value struct.
#[derive(Clone, Copy)]
struct RemainderColumn<'a> {
    structs: &'a StructArray,
    metadata: &'a dyn Array,
    value: &'a dyn Array,
}

/// Resolves the remainder of `root`, or nothing when the column is not an unshredded Variant.
fn remainder_column(root: &StructArray) -> Option<RemainderColumn<'_>> {
    let mut remainders = root
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name() == JSON2_REMAINDER_FIELD_NAME);
    let (index, field) = remainders.next()?;
    if remainders.next().is_some() || field.try_extension_type::<VariantType>().is_err() {
        return None;
    }
    let structs = root.column(index).as_any().downcast_ref::<StructArray>()?;
    if structs.fields().len() != 2 {
        return None;
    }
    let metadata = structs.column_by_name(VARIANT_METADATA_FIELD)?;
    let value = structs.column_by_name(VARIANT_VALUE_FIELD)?;
    Some(RemainderColumn {
        structs,
        metadata: metadata.as_ref(),
        value: value.as_ref(),
    })
}

/// Returns the shape of one row, or nothing when the row has a null or empty one.
fn shape_bytes(shapes: &DictionaryArray<UInt32Type>, row: usize) -> Option<&[u8]> {
    let values = shapes.values().as_any().downcast_ref::<BinaryArray>()?;
    let key = shapes.key(row)?;
    (values.is_valid(key) && !values.value(key).is_empty()).then(|| values.value(key))
}

/// Counters of path-index processing for one or more batches.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PathTermsStats {
    pub(crate) rows: usize,
    pub(crate) consumed_rows: usize,
    pub(crate) empty_rows: usize,
    pub(crate) shaped_rows: usize,
    pub(crate) fallback_rows: usize,
    pub(crate) unknown_rows: usize,
    pub(crate) shape_bytes: usize,
    pub(crate) registered_shapes: usize,
    pub(crate) skipped_registrations: usize,
}

impl std::ops::AddAssign for PathTermsStats {
    fn add_assign(&mut self, other: Self) {
        self.rows += other.rows;
        self.consumed_rows += other.consumed_rows;
        self.empty_rows += other.empty_rows;
        self.shaped_rows += other.shaped_rows;
        self.fallback_rows += other.fallback_rows;
        self.unknown_rows += other.unknown_rows;
        self.shape_bytes += other.shape_bytes;
        self.registered_shapes += other.registered_shapes;
        self.skipped_registrations += other.skipped_registrations;
    }
}

struct ShapeBatch<'a> {
    root: &'a StructArray,
    remainder: RemainderColumn<'a>,
    shapes: Option<&'a DictionaryArray<UInt32Type>>,
    registered: Option<(u32, &'a [u8], &'a [u8])>,
    stats: PathTermsStats,
}

impl<'a> ShapeBatch<'a> {
    fn new(root: &'a StructArray) -> Option<Self> {
        Some(Self {
            root,
            remainder: remainder_column(root)?,
            shapes: remainder_shape(root),
            registered: None,
            stats: PathTermsStats::default(),
        })
    }

    fn push_row(&mut self, builder: &mut PathIndexBuilder, row: usize) -> bool {
        self.stats.consumed_rows += 1;
        let result = catch_unwind(AssertUnwindSafe(|| {
            if self.root.is_null(row) || self.remainder.structs.is_null(row) {
                return builder.builder.finish_row().then_some((0, false));
            }
            let metadata = binary_value(self.remainder.metadata, row)?;
            let value = binary_value(self.remainder.value, row)?;
            if metadata.is_empty() || value.is_empty() {
                return None;
            }
            let variant = Variant::new(metadata, value);
            if !matches!(&variant, Variant::Object(_)) {
                return None;
            }
            let shape = self.shapes.and_then(|shapes| shape_bytes(shapes, row));
            let Some(shape) = shape else {
                self.registered = None;
                let mut visits = 0;
                register_value(variant, 0, 0, &mut visits, &mut builder.builder)?;
                return builder.builder.finish_row().then_some((0, false));
            };
            let segment = builder.builder.current_segment()?;
            let reuse = self
                .registered
                .is_some_and(|(last_segment, last_metadata, last_shape)| {
                    segment == last_segment && metadata == last_metadata && shape == last_shape
                });
            let dictionary = VariantMetadata::new(metadata);
            let mut matcher = ShapeMatcher {
                visits: 0,
                builder: &mut builder.builder,
                mode: if reuse {
                    RegisterMode::Skip
                } else {
                    RegisterMode::Register
                },
                dictionary: &dictionary,
                input: Some(shape),
                empty_container: false,
            };
            matcher.register_and_match(variant, 0, 0)?;
            let matched = !matcher.empty_container
                && matcher.input.is_some_and(|remaining| remaining.is_empty());
            if reuse && !matched {
                // Skipped prefixes require a complete registration after a late mismatch.
                let mut visits = 0;
                register_value(
                    Variant::new(metadata, value),
                    0,
                    0,
                    &mut visits,
                    &mut builder.builder,
                )?;
            }
            if !builder.builder.finish_row() {
                return None;
            }
            self.registered = matched.then_some((segment, metadata, shape));
            Some((if matched { shape.len() } else { 0 }, reuse && matched))
        }));
        match result {
            Ok(Some((0, _))) if self.root.is_null(row) || self.remainder.structs.is_null(row) => {
                self.stats.empty_rows += 1;
                true
            }
            Ok(Some((bytes, skipped))) if bytes > 0 => {
                self.stats.shaped_rows += 1;
                self.stats.shape_bytes += bytes;
                if skipped {
                    self.stats.skipped_registrations += 1;
                } else {
                    self.stats.registered_shapes += 1;
                }
                true
            }
            Ok(Some(_)) => {
                self.stats.fallback_rows += 1;
                true
            }
            _ => {
                self.registered = None;
                self.stats.unknown_rows += 1;
                false
            }
        }
    }
}

#[cfg(test)]
pub(crate) struct BatchPathTerms<'a> {
    root: &'a StructArray,
    offset: usize,
    len: usize,
    current: PathTerms,
    stats: PathTermsStats,
}

#[cfg(test)]
impl<'a> BatchPathTerms<'a> {
    pub(crate) fn new(root: &'a StructArray, offset: usize, len: usize) -> Option<Self> {
        if offset.checked_add(len)? > root.len() {
            return None;
        }
        remainder_column(root)?;
        Some(Self {
            root,
            offset,
            len,
            current: PathTerms::new(),
            stats: PathTermsStats {
                rows: len,
                ..Default::default()
            },
        })
    }

    pub(crate) fn stats(&self) -> PathTermsStats {
        self.stats
    }

    pub(crate) fn terms(&mut self, index: usize) -> Option<&PathTerms> {
        if index >= self.len {
            return None;
        }
        let row = self.offset + index;
        self.stats.consumed_rows += 1;
        let Some(terms) = row_terms(self.root, row) else {
            self.stats.unknown_rows += 1;
            return None;
        };
        self.current = terms;
        let remainder = remainder_column(self.root)?;
        if self.root.is_null(row) || remainder.structs.is_null(row) {
            self.stats.empty_rows += 1;
        } else if let (Some(metadata), Some(value), Some(shape)) = (
            binary_value(remainder.metadata, row),
            binary_value(remainder.value, row),
            remainder_shape(self.root).and_then(|shapes| shape_bytes(shapes, row)),
        ) {
            if shape_matches(metadata, value, shape) {
                self.stats.shaped_rows += 1;
                self.stats.shape_bytes += shape.len();
            } else {
                self.stats.fallback_rows += 1;
            }
        } else {
            self.stats.fallback_rows += 1;
        }
        Some(&self.current)
    }
}

#[cfg(test)]
fn shape_matches(metadata: &[u8], value: &[u8], shape: &[u8]) -> bool {
    catch_unwind(AssertUnwindSafe(|| {
        let value = Variant::new(metadata, value);
        if !matches!(&value, Variant::Object(_)) {
            return false;
        }
        let dictionary = VariantMetadata::new(metadata);
        let Some(mut builder) = Builder::new(0, 1, usize::MAX) else {
            return false;
        };
        let mut matcher = ShapeMatcher {
            visits: 0,
            builder: &mut builder,
            mode: RegisterMode::Skip,
            dictionary: &dictionary,
            input: Some(shape),
            empty_container: false,
        };
        matcher.register_and_match(value, 0, 0).is_some()
            && matcher.input.is_some_and(|input| input.is_empty())
    }))
    .unwrap_or(false)
}

#[derive(Clone, Copy)]
enum RegisterMode {
    Register,
    Skip,
}

fn match_tag(input: &mut Option<&[u8]>, tag: u8) -> bool {
    let Some(bytes) = input.as_mut() else {
        return false;
    };
    if bytes.first() != Some(&tag) {
        *input = None;
        return false;
    }
    *bytes = &bytes[1..];
    true
}

fn match_uint(input: &mut Option<&[u8]>) -> Option<usize> {
    let value = read_uleb128(input.as_mut()?);
    if value.is_none() {
        *input = None;
    }
    value
}

struct ShapeMatcher<'a, 'data> {
    visits: usize,
    builder: &'a mut Builder,
    mode: RegisterMode,
    dictionary: &'a VariantMetadata<'data>,
    input: Option<&'data [u8]>,
    empty_container: bool,
}

impl ShapeMatcher<'_, '_> {
    fn register_and_match(
        &mut self,
        value: Variant<'_, '_>,
        node: u32,
        depth: usize,
    ) -> Option<()> {
        if depth > MAX_PATH_DEPTH {
            return None;
        }
        self.visits = self.visits.checked_add(1)?;
        if self.visits > MAX_ROW_VISITS {
            return None;
        }
        match value {
            Variant::Object(object) if !object.is_empty() => {
                if match_tag(&mut self.input, OBJECT_TAG)
                    && match_uint(&mut self.input) != Some(object.len())
                {
                    self.input = None;
                }
                for (name, child) in object.iter() {
                    if self.input.is_some() {
                        let name_matches = match_uint(&mut self.input)
                            .and_then(|id| self.dictionary.get(id).ok())
                            == Some(name);
                        if !name_matches {
                            self.input = None;
                        }
                    }
                    let child_node = match self.mode {
                        RegisterMode::Register => self.builder.child(node, Edge::Field(name))?,
                        RegisterMode::Skip => node,
                    };
                    self.register_and_match(child, child_node, depth + 1)?;
                }
            }
            Variant::List(list) if !list.is_empty() => {
                if match_tag(&mut self.input, ARRAY_TAG)
                    && match_uint(&mut self.input) != Some(list.len())
                {
                    self.input = None;
                }
                let child_node = match self.mode {
                    RegisterMode::Register => self.builder.child(node, Edge::ArrayElement)?,
                    RegisterMode::Skip => node,
                };
                for child in list.iter() {
                    self.register_and_match(child, child_node, depth + 1)?;
                }
            }
            Variant::Object(_) | Variant::List(_) => {
                // Shape leaves do not distinguish empty containers from scalar values.
                self.empty_container = true;
                match_tag(&mut self.input, LEAF_TAG);
            }
            _ => {
                match_tag(&mut self.input, LEAF_TAG);
            }
        }
        Some(())
    }
}

const LEAF_TAG: u8 = 0;
const OBJECT_TAG: u8 = 2;
const ARRAY_TAG: u8 = 3;

fn read_uleb128(input: &mut &[u8]) -> Option<usize> {
    let mut value = 0;
    let mut shift = 0;
    loop {
        let (&byte, rest) = input.split_first()?;
        *input = rest;
        let part = usize::from(byte & 0x7f);
        if shift >= usize::BITS || part > (usize::MAX >> shift) {
            return None;
        }
        value |= part << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
    }
}

/// Fixtures that build the writer-internal remainder shape, shared by the path-terms tests.
#[cfg(test)]
pub(crate) mod test_support {
    use datatypes::arrow::array::{ArrayRef, UInt32Array};

    use super::*;

    fn write_uleb128(out: &mut Vec<u8>, mut value: usize) {
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if value == 0 {
                out.push(byte);
                return;
            }
            out.push(byte | 0x80);
        }
    }

    fn encode_shape(dictionary: &VariantMetadata<'_>, value: Variant<'_, '_>, out: &mut Vec<u8>) {
        match value {
            Variant::Object(object) if !object.is_empty() => {
                out.push(OBJECT_TAG);
                write_uleb128(out, object.len());
                for (name, child) in object.iter() {
                    let (id, _) = dictionary.get_entry(name).unwrap();
                    write_uleb128(out, id as usize);
                    encode_shape(dictionary, child, out);
                }
            }
            Variant::List(list) if !list.is_empty() => {
                out.push(ARRAY_TAG);
                write_uleb128(out, list.len());
                for child in list.iter() {
                    encode_shape(dictionary, child, out);
                }
            }
            _ => out.push(LEAF_TAG),
        }
    }

    /// Builds the shape a capturing writer records for one row of a JSON2 value column.
    pub(crate) fn captured_shape(array: &ArrayRef, row: usize) -> Option<Vec<u8>> {
        let remainder = remainder_column(array.as_any().downcast_ref::<StructArray>()?)?;
        let metadata = binary_value(remainder.metadata, row)?;
        let value = binary_value(remainder.value, row)?;
        if metadata.is_empty() || value.is_empty() {
            return None;
        }
        let dictionary = VariantMetadata::new(metadata);
        let mut shape = Vec::new();
        encode_shape(&dictionary, Variant::new(metadata, value), &mut shape);
        Some(shape)
    }

    /// Returns `array` with a marked shape column, interning equal shapes into one dictionary value.
    pub(crate) fn with_captured_shape(array: &ArrayRef, shapes: &[Option<Vec<u8>>]) -> ArrayRef {
        let root = array.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(root.len(), shapes.len());
        let mut keys = Vec::with_capacity(shapes.len());
        let mut values: Vec<Option<&[u8]>> = Vec::new();
        let mut interned: HashMap<Option<&[u8]>, u32> = HashMap::new();
        for shape in shapes {
            let key = *interned.entry(shape.as_deref()).or_insert_with(|| {
                values.push(shape.as_deref());
                values.len() as u32 - 1
            });
            keys.push(Some(key));
        }
        let shape = DictionaryArray::<UInt32Type>::try_new(
            UInt32Array::from(keys),
            Arc::new(BinaryArray::from(values)),
        )
        .unwrap();
        Arc::new(datatypes::vectors::json::with_remainder_shape(
            root,
            Arc::new(shape),
        ))
    }
}

fn supported_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean | DataType::Int64 | DataType::Float64
    ) || data_type.is_string()
}

/// A necessary path condition; a matching key only identifies a candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PathCondition {
    Path {
        column: String,
        segments: Vec<JsonPathSegment>,
        term: Vec<u8>,
    },
    And(Vec<PathCondition>),
    Or(Vec<PathCondition>),
}

fn json_get_path(expr: &Expr, metadata: &RegionMetadata) -> Option<PathCondition> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    if function.func.name() != json_get::NAME || !(2..=3).contains(&function.args.len()) {
        return None;
    }
    let Expr::Column(column) = &function.args[0] else {
        return None;
    };
    if !metadata
        .column_by_name(&column.name)?
        .column_schema
        .data_type
        .is_json2()
    {
        return None;
    }
    if let Some(arg) = function.args.get(2) {
        let value = arg.as_literal()?;
        if !value.is_null() || !supported_type(&value.data_type()) {
            return None;
        }
    }
    let path = function.args[1].as_literal()?.try_as_str()??;
    let segments = json_get::json_path_segments(path).ok()??;
    if segments.is_empty()
        || segments.len() > MAX_PATH_DEPTH
        || segments.iter().any(|segment| {
            matches!(segment, JsonPathSegment::Key(key) if key == JSON2_REMAINDER_FIELD_NAME)
        })
    {
        return None;
    }
    let mut term = Vec::new();
    for segment in &segments {
        match segment {
            JsonPathSegment::Key(key) => append_key(&mut term, key)?,
            JsonPathSegment::Array => append_array(&mut term)?,
        }
    }
    Some(PathCondition::Path {
        column: column.name.clone(),
        segments,
        term,
    })
}

fn matches_literal(expr: &Expr, literal: &Expr) -> bool {
    let (Expr::ScalarFunction(function), Some(value)) = (expr, literal.as_literal()) else {
        return false;
    };
    if value.is_null() {
        return false;
    }
    let output = function
        .args
        .get(2)
        .and_then(Expr::as_literal)
        .map_or(DataType::Utf8View, |arg| arg.data_type());
    let literal_type = value.data_type();
    output == literal_type || (output.is_string() && literal_type.is_string())
}

fn time_comparison(column: &Expr, literal: &Expr, metadata: &RegionMetadata) -> bool {
    let (Expr::Column(column), Some(value)) = (column, literal.as_literal()) else {
        return false;
    };
    let time = &metadata.time_index_column().column_schema;
    column.name == time.name
        && !value.is_null()
        && matches!(value.data_type(), DataType::Timestamp(_, _))
        && value.data_type() == time.data_type.as_arrow_type()
}

fn collect_required(expr: &Expr, metadata: &RegionMetadata) -> Result<Option<PathCondition>, ()> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::And | Operator::Or),
            right,
        }) => {
            let left = collect_required(left, metadata)?;
            let right = collect_required(right, metadata)?;
            match (op, left, right) {
                (Operator::And, None, other) | (Operator::And, other, None) => Ok(other),
                (Operator::And, Some(left), Some(right)) => {
                    Ok(Some(PathCondition::And(vec![left, right])))
                }
                (Operator::Or, Some(left), Some(right)) => {
                    Ok(Some(PathCondition::Or(vec![left, right])))
                }
                (Operator::Or, _, _) => Ok(None),
                _ => Err(()),
            }
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            if matches!(
                op,
                Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            ) && (time_comparison(left, right, metadata)
                || time_comparison(right, left, metadata))
            {
                return Ok(None);
            }
            if *op != Operator::Eq {
                return Err(());
            }
            let path = if matches_literal(left, right) {
                json_get_path(left, metadata)
            } else if matches_literal(right, left) {
                json_get_path(right, metadata)
            } else {
                None
            };
            path.map(Some).ok_or(())
        }
        Expr::IsNotNull(expr) => json_get_path(expr, metadata).map(Some).ok_or(()),
        _ => Err(()),
    }
}

/// Returns a conservative condition for the entire filter set, or no constraint.
/// Unsupported expressions disable the whole condition, even under `AND` or `OR`.
pub(crate) fn required_paths(exprs: &[Expr], metadata: &RegionMetadata) -> Option<PathCondition> {
    let mut paths = Vec::new();
    for expr in exprs {
        if let Some(path) = collect_required(expr, metadata).ok()? {
            paths.push(path);
        }
    }
    match paths.len() {
        0 => None,
        1 => paths.pop(),
        _ => Some(PathCondition::And(paths)),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use api::v1::SemanticType;
    use common_function::scalars::json::json_get::JsonGetWithType;
    use datafusion_common::ScalarValue;
    use datafusion_expr::expr::{Cast, ScalarFunction};
    use datafusion_expr::{col, lit};
    use datatypes::arrow::array::{ArrayRef, BinaryViewArray, Int64Array, StringArray};
    use datatypes::arrow::buffer::NullBuffer;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use parquet::variant::json_to_variant;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;

    use super::*;

    fn root(values: Vec<Option<&str>>, nulls: Option<NullBuffer>) -> StructArray {
        let input: ArrayRef = Arc::new(StringArray::from(values));
        let variant = json_to_variant(&input).unwrap();
        let field = Arc::new(variant.field(JSON2_REMAINDER_FIELD_NAME));
        StructArray::new(
            vec![field].into(),
            vec![Arc::new(variant.into_inner())],
            nulls,
        )
    }

    fn root_from_variant(variant: StructArray) -> StructArray {
        let field = Arc::new(
            arrow_schema::Field::new(
                JSON2_REMAINDER_FIELD_NAME,
                variant.data_type().clone(),
                true,
            )
            .with_extension_type(VariantType),
        );
        StructArray::new(vec![field].into(), vec![Arc::new(variant)], None)
    }

    fn root_from_parts(metadata: &[u8], value: &[u8]) -> StructArray {
        let fields = arrow_schema::Fields::from(vec![
            Arc::new(arrow_schema::Field::new(
                "metadata",
                DataType::BinaryView,
                false,
            )),
            Arc::new(arrow_schema::Field::new(
                "value",
                DataType::BinaryView,
                false,
            )),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(BinaryViewArray::from(vec![Some(metadata)])),
            Arc::new(BinaryViewArray::from(vec![Some(value)])),
        ];
        root_from_variant(StructArray::new(fields, columns, None))
    }

    fn root_from_row_parts(rows: &[(Vec<u8>, Vec<u8>)]) -> StructArray {
        let fields = arrow_schema::Fields::from(vec![
            Arc::new(arrow_schema::Field::new(
                "metadata",
                DataType::BinaryView,
                false,
            )),
            Arc::new(arrow_schema::Field::new(
                "value",
                DataType::BinaryView,
                false,
            )),
        ]);
        let metadata: Vec<_> = rows
            .iter()
            .map(|(metadata, _)| Some(metadata.as_slice()))
            .collect();
        let values: Vec<_> = rows
            .iter()
            .map(|(_, value)| Some(value.as_slice()))
            .collect();
        root_from_variant(StructArray::new(
            fields,
            vec![
                Arc::new(BinaryViewArray::from(metadata)),
                Arc::new(BinaryViewArray::from(values)),
            ],
            None,
        ))
    }

    fn get(path: &str) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            JsonGetWithType::udf(),
            vec![col("j"), lit(path)],
        ))
    }

    fn typed_get(path: &str, with_type: ScalarValue) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            JsonGetWithType::udf(),
            vec![col("j"), lit(path), Expr::Literal(with_type, None)],
        ))
    }

    fn metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "j",
                    ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 2,
            });
        builder.build().unwrap()
    }

    fn condition(path: &str) -> PathCondition {
        required_paths(&[get(path).is_not_null()], &metadata()).unwrap()
    }

    fn term(path: &str) -> Vec<u8> {
        let PathCondition::Path { term, .. } = condition(path) else {
            panic!("expected a path");
        };
        term
    }

    fn terms(paths: &[&str]) -> HashSet<Vec<u8>> {
        paths.iter().map(|path| term(path)).collect()
    }

    #[test]
    fn dedicated_shape_lookup_matches_walk_after_reordering_and_slicing() {
        use datatypes::arrow::array::UInt32Array;
        use datatypes::arrow::compute::take;
        use index::json_path::Directory;

        let plain: ArrayRef = Arc::new(root(
            vec![
                Some(r#"{"a":{"x":1},"z":0}"#),
                Some(r#"{"a":{"y":1},"z":0}"#),
                Some(r#"{"a":{"x":2},"z":3}"#),
                Some(r#"{"a":{"y":2},"z":3}"#),
            ],
            None,
        ));
        let shapes: Vec<_> = (0..plain.len())
            .map(|row| test_support::captured_shape(&plain, row))
            .collect();
        let shaped = test_support::with_captured_shape(&plain, &shapes);
        let order = UInt32Array::from(vec![3, 0, 2, 1, 0, 3]);
        let plain = take(plain.as_ref(), &order, None).unwrap();
        let shaped = take(shaped.as_ref(), &order, None).unwrap();
        let mut fast = PathIndexBuilder::new(3, 6, Some(1024 * 1024)).unwrap();
        let mut reference = PathIndexBuilder::new(3, 6, Some(1024 * 1024)).unwrap();
        let mut stats = PathTermsStats::default();
        for (offset, len) in [(0, 3), (3, 3)] {
            let shaped_slice = shaped.slice(offset, len);
            let plain_slice = plain.slice(offset, len);
            let shaped_root = shaped_slice.as_any().downcast_ref::<StructArray>().unwrap();
            let plain_root = plain_slice.as_any().downcast_ref::<StructArray>().unwrap();
            let (ok, batch_stats) = fast.push_rows(shaped_root, len);
            assert!(ok);
            stats += batch_stats;
            for row in 0..len {
                reference.push_row(plain_root, row).unwrap();
            }
        }
        assert_eq!(stats.rows, 6);
        assert_eq!(stats.consumed_rows, 6);
        assert_eq!(stats.shaped_rows, 6);
        assert!(stats.registered_shapes >= 2);
        assert_eq!(stats.skipped_registrations, 1);
        assert_eq!(stats.fallback_rows, 0);
        let fast_blob = fast.finish().unwrap();
        let reference_blob = reference.finish().unwrap();
        let fast = Directory::parse(&fast_blob, 3, 6).unwrap();
        let reference = Directory::parse(&reference_blob, 3, 6).unwrap();
        for path in [
            vec![Edge::Field("a")],
            vec![Edge::Field("a"), Edge::Field("x")],
            vec![Edge::Field("a"), Edge::Field("y")],
            vec![Edge::Field("z")],
            vec![Edge::Field("missing")],
        ] {
            assert_eq!(fast.lookup(&path), reference.lookup(&path));
        }
        assert_eq!(
            fast.lookup(&[Edge::Field("a"), Edge::Field("x")]),
            Some(std::iter::once(0..6).collect())
        );
        assert_eq!(
            fast.lookup(&[Edge::Field("a"), Edge::Field("y")]),
            Some(std::iter::once(0..6).collect())
        );
    }

    #[test]
    fn dedicated_shape_fallback_does_not_publish_partial_rows() {
        use index::json_path::Directory;

        let plain: ArrayRef = Arc::new(root(
            vec![
                Some(r#"{"a":{"x":1},"z":0}"#),
                Some(r#"{"a":{"y":1},"z":0}"#),
                Some(r#"{"a":{"x":2},"z":3}"#),
                Some(r#"{"a":{"y":2},"z":3}"#),
            ],
            None,
        ));
        let valid = test_support::captured_shape(&plain, 0).unwrap();
        let mut corrupt = test_support::captured_shape(&plain, 1).unwrap();
        corrupt.pop();
        let shaped = test_support::with_captured_shape(
            &plain,
            &[Some(valid.clone()), Some(corrupt), None, Some(vec![255])],
        );
        let root = shaped.as_any().downcast_ref::<StructArray>().unwrap();
        let original = plain.as_any().downcast_ref::<StructArray>().unwrap();
        let mut fast = PathIndexBuilder::new(3, 1, Some(1024 * 1024)).unwrap();
        let mut reference = PathIndexBuilder::new(3, 1, Some(1024 * 1024)).unwrap();
        let (ok, stats) = fast.push_rows(root, 4);
        assert!(ok);
        assert_eq!(stats.rows, 4);
        assert_eq!(stats.consumed_rows, 4);
        assert_eq!(stats.shaped_rows, 1);
        assert_eq!(stats.registered_shapes, 1);
        assert_eq!(stats.fallback_rows, 3);
        for row in 0..4 {
            reference.push_row(original, row).unwrap();
        }
        let fast_blob = fast.finish().unwrap();
        let reference_blob = reference.finish().unwrap();
        let fast = Directory::parse(&fast_blob, 3, 4).unwrap();
        let reference = Directory::parse(&reference_blob, 3, 4).unwrap();
        for path in [
            vec![Edge::Field("a"), Edge::Field("x")],
            vec![Edge::Field("a"), Edge::Field("y")],
            vec![Edge::Field("z")],
            vec![Edge::Field("missing")],
        ] {
            assert_eq!(fast.lookup(&path), reference.lookup(&path));
        }
        assert_eq!(
            fast.lookup(&[Edge::Field("a"), Edge::Field("x")]),
            Some(vec![0..1, 2..3])
        );
        assert_eq!(
            fast.lookup(&[Edge::Field("a"), Edge::Field("y")]),
            Some(vec![1..2, 3..4])
        );
    }

    #[test]
    fn dedicated_shape_unknown_tag_falls_back_to_original_walk() {
        use index::json_path::Directory;

        let plain: ArrayRef = Arc::new(root(vec![Some(r#"{"a":{"x":1}}"#)], None));
        let shaped = test_support::with_captured_shape(&plain, &[Some(vec![255])]);
        let root = shaped.as_any().downcast_ref::<StructArray>().unwrap();
        let mut fast = PathIndexBuilder::new(3, 1, Some(1024 * 1024)).unwrap();
        let (ok, stats) = fast.push_rows(root, 1);
        assert!(ok);
        assert_eq!(stats.fallback_rows, 1);
        let blob = fast.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 1).unwrap();
        assert_eq!(
            directory.lookup(&[Edge::Field("a"), Edge::Field("x")]),
            Some(std::iter::once(0..1).collect())
        );
    }

    #[test]
    fn dedicated_shape_many_terms_registers_without_losing_paths() {
        use index::json_path::Directory;

        let count = MAX_ROW_TERMS + 1;
        let document = format!(
            "{{{}}}",
            (0..count)
                .map(|index| format!("\"k{index}\":0"))
                .collect::<Vec<_>>()
                .join(",")
        );
        let plain: ArrayRef = Arc::new(root(vec![Some(&document)], None));
        let shape = test_support::captured_shape(&plain, 0).unwrap();
        let shaped = test_support::with_captured_shape(&plain, &[Some(shape)]);
        let root = shaped.as_any().downcast_ref::<StructArray>().unwrap();
        let mut builder = PathIndexBuilder::new(3, 1, None).unwrap();
        let (ok, stats) = builder.push_rows(root, 1);
        assert!(ok);
        assert_eq!(stats.shaped_rows, 1);
        assert_eq!(stats.fallback_rows, 0);
        let blob = builder.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 1).unwrap();
        let last = format!("k{}", count - 1);
        assert_eq!(
            directory.lookup(&[Edge::Field(&last)]),
            Some(std::iter::once(0..1).collect())
        );
    }

    #[test]
    fn dedicated_shape_large_key_registers_without_losing_paths() {
        use index::json_path::Directory;

        let key = "x".repeat(MAX_ROW_TERM_BYTES);
        let document = format!("{{\"{key}\":0}}");
        let plain: ArrayRef = Arc::new(root(vec![Some(&document)], None));
        let shape = test_support::captured_shape(&plain, 0).unwrap();
        let shaped = test_support::with_captured_shape(&plain, &[Some(shape)]);
        let root = shaped.as_any().downcast_ref::<StructArray>().unwrap();
        let mut builder = PathIndexBuilder::new(3, 1, None).unwrap();
        let (ok, stats) = builder.push_rows(root, 1);
        assert!(ok);
        assert_eq!(stats.shaped_rows, 1);
        assert_eq!(stats.fallback_rows, 0);
        let blob = builder.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 1).unwrap();
        assert_eq!(
            directory.lookup(&[Edge::Field(&key)]),
            Some(std::iter::once(0..1).collect())
        );
    }

    fn compare_directories(
        shaped: &StructArray,
        plain: &StructArray,
        granularity: u32,
        paths: &[Vec<Edge<'_>>],
    ) -> PathTermsStats {
        use index::json_path::Directory;

        let mut fast = PathIndexBuilder::new(3, granularity, None).unwrap();
        let mut reference = PathIndexBuilder::new(3, granularity, None).unwrap();
        let (ok, stats) = fast.push_rows(shaped, shaped.len());
        assert!(ok);
        for row in 0..plain.len() {
            reference.push_row(plain, row).unwrap();
        }
        let fast_blob = fast.finish().unwrap();
        let reference_blob = reference.finish().unwrap();
        let fast = Directory::parse(&fast_blob, 3, shaped.len() as u64).unwrap();
        let reference = Directory::parse(&reference_blob, 3, plain.len() as u64).unwrap();
        for path in paths {
            assert_eq!(fast.lookup(path), reference.lookup(path), "{path:?}");
        }
        stats
    }

    #[test]
    fn dedicated_shape_same_metadata_and_root_count_cannot_hide_nested_paths() {
        use index::json_path::Directory;

        use parquet::variant::VariantBuilder;

        let build = |nested: bool, scalar: i64| {
            let mut builder = VariantBuilder::new().with_field_names(["a", "b", "c"]);
            {
                let mut root = builder.new_object();
                let mut a = root.new_object("a");
                if nested {
                    let mut b = a.new_object("b");
                    b.insert("c", scalar);
                    b.finish();
                } else {
                    a.insert("b", scalar);
                    a.insert("c", scalar);
                }
                a.finish();
                root.finish();
            }
            builder.finish()
        };
        let plain: ArrayRef = Arc::new(root_from_row_parts(&[
            build(true, 1),
            build(false, 1),
            build(true, 2),
        ]));
        let remainder =
            remainder_column(plain.as_any().downcast_ref::<StructArray>().unwrap()).unwrap();
        let metadata0 = binary_value(remainder.metadata, 0).unwrap();
        assert_eq!(metadata0, binary_value(remainder.metadata, 1).unwrap());
        assert_eq!(metadata0, binary_value(remainder.metadata, 2).unwrap());
        let shape = test_support::captured_shape(&plain, 0).unwrap();
        let shaped = test_support::with_captured_shape(
            &plain,
            &[Some(shape.clone()), Some(shape.clone()), Some(shape)],
        );
        let shaped_root = shaped.as_any().downcast_ref::<StructArray>().unwrap();
        let plain_root = plain.as_any().downcast_ref::<StructArray>().unwrap();
        let paths = [
            vec![Edge::Field("a"), Edge::Field("b"), Edge::Field("c")],
            vec![Edge::Field("a"), Edge::Field("c")],
        ];
        let stats = compare_directories(shaped_root, plain_root, 8, &paths);
        assert_eq!(stats.registered_shapes, 2);
        assert_eq!(stats.skipped_registrations, 0);
        assert_eq!(stats.fallback_rows, 1);

        let mut fast = PathIndexBuilder::new(3, 1, None).unwrap();
        assert!(fast.push_rows(shaped_root, 3).0);
        let blob = fast.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 3).unwrap();
        assert_eq!(directory.lookup(&paths[0]), Some(vec![0..1, 2..3]));
        assert_eq!(
            directory.lookup(&paths[1]),
            Some(std::iter::once(1..2).collect())
        );
    }

    #[test]
    fn dedicated_shape_rejects_duplicate_key_shape_before_registration_or_reuse() {
        use parquet::variant::VariantBuilder;

        let build = |duplicate_key: bool| {
            let mut builder = VariantBuilder::new().with_field_names(["a", "b", "c"]);
            {
                let mut object = builder.new_object();
                if duplicate_key {
                    let mut child = object.new_object("a");
                    child.insert("b", 1_i64);
                    child.finish();
                }
                {
                    let mut child = object.new_object("a");
                    child.insert("c", 1_i64);
                    child.finish();
                }
                object.finish();
            }
            builder.finish()
        };
        let plain: ArrayRef = Arc::new(root_from_row_parts(&[build(false), build(true)]));
        let remainder =
            remainder_column(plain.as_any().downcast_ref::<StructArray>().unwrap()).unwrap();
        assert_eq!(
            binary_value(remainder.metadata, 0),
            binary_value(remainder.metadata, 1)
        );
        let valid = test_support::captured_shape(&plain, 0).unwrap();
        let mut duplicate_shape = vec![OBJECT_TAG, 2];
        duplicate_shape.extend_from_slice(&valid[2..]);
        duplicate_shape.extend_from_slice(&[0, OBJECT_TAG, 1, 1, LEAF_TAG]);
        let shaped =
            test_support::with_captured_shape(&plain, &[Some(valid), Some(duplicate_shape)]);
        let paths = [
            vec![Edge::Field("a"), Edge::Field("b")],
            vec![Edge::Field("a"), Edge::Field("c")],
        ];
        let stats = compare_directories(
            shaped.as_any().downcast_ref::<StructArray>().unwrap(),
            plain.as_any().downcast_ref::<StructArray>().unwrap(),
            1,
            &paths,
        );
        assert_eq!(stats.registered_shapes, 1);
        assert_eq!(stats.fallback_rows, 1);
        assert_eq!(stats.skipped_registrations, 0);
        let mut builder = PathIndexBuilder::new(3, 1, None).unwrap();
        assert!(
            builder
                .push_rows(shaped.as_any().downcast_ref::<StructArray>().unwrap(), 2)
                .0
        );
        let blob = builder.finish().unwrap();
        let directory = index::json_path::Directory::parse(&blob, 3, 2).unwrap();
        assert_eq!(
            directory.lookup(&paths[1]),
            Some(std::iter::once(0..2).collect())
        );
    }

    #[test]
    fn dedicated_shape_first_hit_segments_batches_and_absent_shape() {
        let plain: ArrayRef = Arc::new(root(vec![Some(r#"{"a":{"b":[{"c":1}]}}"#); 6], None));
        let shape = test_support::captured_shape(&plain, 0).unwrap();
        let shaped = test_support::with_captured_shape(&plain, &vec![Some(shape); 6]);
        let paths = [vec![
            Edge::Field("a"),
            Edge::Field("b"),
            Edge::ArrayElement,
            Edge::Field("c"),
        ]];
        let stats = compare_directories(
            shaped.as_any().downcast_ref::<StructArray>().unwrap(),
            plain.as_any().downcast_ref::<StructArray>().unwrap(),
            2,
            &paths,
        );
        assert_eq!(stats.shaped_rows, 6);
        assert_eq!(stats.registered_shapes, 3);
        assert_eq!(stats.skipped_registrations, 3);
        assert_eq!(stats.fallback_rows, 0);
        let no_shape = compare_directories(
            plain.as_any().downcast_ref::<StructArray>().unwrap(),
            plain.as_any().downcast_ref::<StructArray>().unwrap(),
            2,
            &paths,
        );
        assert_eq!(no_shape.fallback_rows, 6);
        assert_eq!(no_shape.skipped_registrations, 0);

        let mut fast = PathIndexBuilder::new(3, 20, None).unwrap();
        let mut stats = PathTermsStats::default();
        for offset in [0, 3] {
            let slice = shaped.slice(offset, 3);
            let (ok, batch) =
                fast.push_rows(slice.as_any().downcast_ref::<StructArray>().unwrap(), 3);
            assert!(ok);
            stats += batch;
        }
        assert_eq!(stats.registered_shapes, 2);
        assert_eq!(stats.skipped_registrations, 4);
        assert!(fast.finish().is_some());
    }

    #[test]
    fn dedicated_shape_trailing_bytes_and_empty_containers_fall_back() {
        let plain: ArrayRef = Arc::new(root(
            vec![
                Some(r#"{"a":1}"#),
                Some(r#"{"a":2}"#),
                Some(r#"{"a":{}}"#),
                Some(r#"{"a":[]}"#),
                Some("{}"),
            ],
            None,
        ));
        let valid = test_support::captured_shape(&plain, 0).unwrap();
        let mut trailing = valid.clone();
        trailing.push(LEAF_TAG);
        let shapes = [
            Some(valid),
            Some(trailing),
            Some(vec![OBJECT_TAG, 1, 0, LEAF_TAG]),
            Some(vec![OBJECT_TAG, 1, 0, LEAF_TAG]),
            Some(vec![LEAF_TAG]),
        ];
        let shaped = test_support::with_captured_shape(&plain, &shapes);
        let paths = [
            vec![Edge::Field("a")],
            vec![Edge::Field("a"), Edge::ArrayElement],
        ];
        let stats = compare_directories(
            shaped.as_any().downcast_ref::<StructArray>().unwrap(),
            plain.as_any().downcast_ref::<StructArray>().unwrap(),
            8,
            &paths,
        );
        assert_eq!(stats.registered_shapes, 1);
        assert_eq!(stats.skipped_registrations, 0);
        assert_eq!(stats.fallback_rows, 4);
    }

    #[test]
    fn dedicated_shape_unreadable_remainder_abandons_column() {
        let plain: ArrayRef = Arc::new(root(vec![Some(r#"{"a":1}"#), Some(r#"{"a":2}"#)], None));
        let base = plain.as_any().downcast_ref::<StructArray>().unwrap();
        let remainder = remainder_column(base).unwrap();
        let metadata = binary_value(remainder.metadata, 0).unwrap();
        let value = binary_value(remainder.value, 0).unwrap();
        let shape = test_support::captured_shape(&plain, 0).unwrap();
        for bad_value in [Some(&[0xff][..]), None] {
            let fields = arrow_schema::Fields::from(vec![
                Arc::new(arrow_schema::Field::new(
                    "metadata",
                    DataType::BinaryView,
                    false,
                )),
                Arc::new(arrow_schema::Field::new(
                    "value",
                    DataType::BinaryView,
                    true,
                )),
            ]);
            let damaged = StructArray::new(
                fields,
                vec![
                    Arc::new(BinaryViewArray::from(vec![Some(metadata), Some(metadata)])),
                    Arc::new(BinaryViewArray::from(vec![Some(value), bad_value])),
                ],
                None,
            );
            let damaged: ArrayRef = Arc::new(root_from_variant(damaged));
            let damaged = test_support::with_captured_shape(
                &damaged,
                &[Some(shape.clone()), Some(shape.clone())],
            );
            let mut builder = PathIndexBuilder::new(3, 8, None).unwrap();
            let (ok, stats) =
                builder.push_rows(damaged.as_any().downcast_ref::<StructArray>().unwrap(), 2);
            assert!(!ok);
            assert_eq!(stats.consumed_rows, 2);
            assert_eq!(stats.unknown_rows, 1);
        }
    }

    #[test]
    fn dedicated_shape_stats_record_consumed_rows_on_abandonment() {
        let plain: ArrayRef = Arc::new(root(
            vec![Some(r#"{"a":1}"#), Some("1"), Some(r#"{"a":2}"#)],
            None,
        ));
        let shaped = test_support::with_captured_shape(&plain, &[None, None, None]);
        let root = shaped.as_any().downcast_ref::<StructArray>().unwrap();
        let mut builder = PathIndexBuilder::new(3, 1, Some(1024 * 1024)).unwrap();
        let (ok, stats) = builder.push_rows(root, 3);
        assert!(!ok);
        assert_eq!(stats.rows, 3);
        assert_eq!(stats.consumed_rows, 2);
        assert_eq!(stats.fallback_rows, 1);
        assert_eq!(stats.unknown_rows, 1);
    }

    #[test]
    fn row_terms_include_prefixes_and_nulls_with_distinct_segments() {
        let root = root(
            vec![
                Some(r#"{"a":{"b":1,"null":null},"a.b":null,"empty":{},"list":[{"inside":1}]}"#),
                Some("{}"),
                None,
                None,
            ],
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        assert_eq!(
            row_terms(&root, 0),
            Some(terms(&[
                "a",
                "a.b",
                "a.null",
                r#"$."a.b""#,
                "empty",
                "list",
                "list[0]",
                "list[0].inside",
            ]))
        );
        assert_ne!(term("a.b"), term(r#"$."a.b""#));
        assert!(!row_terms(&root, 0).unwrap().contains(&term("a.missing")));
        for row in 1..=3 {
            assert_eq!(row_terms(&root, row), Some(HashSet::new()));
        }
        assert_eq!(row_terms(&root, 4), None);
    }

    #[test]
    fn array_paths_include_element_prefixes_and_keep_literal_keys_distinct() {
        let root = root(
            vec![
                Some(
                    r#"{"a":{"b":[{"id":null},{"id":1},[1]]},"empty":[],"keys":{"0":1,"[*]":1,"":1}}"#,
                ),
                Some(r#"{"a":{"b":[]}}"#),
                Some(r#"{"a":{"b":{"id":1}}}"#),
            ],
            None,
        );
        let mut expected = terms(&[
            "a",
            "a.b",
            "a.b[0]",
            "a.b[0].id",
            "a.b[0][0]",
            "empty",
            "keys",
            r#"keys["0"]"#,
            r#"keys["[*]"]"#,
        ]);
        // The `json_get` path syntax cannot name an empty object key, so this
        // term is spelled out from the expected segments instead of `term()`.
        let empty_key = {
            let mut encoded = term("keys");
            encoded.push(0);
            encoded.extend_from_slice(&0_u64.to_le_bytes());
            encoded
        };
        expected.insert(empty_key);
        assert_eq!(row_terms(&root, 0), Some(expected));
        assert_ne!(term("keys[0]"), term(r#"keys["0"]"#));
        assert_ne!(term("keys[0]"), term(r#"keys["[*]"]"#));
        assert!(required_paths(&[get(r#"keys[""]"#).is_not_null()], &metadata()).is_none());
        assert_eq!(row_terms(&root, 1), Some(terms(&["a", "a.b"])));
        assert_eq!(row_terms(&root, 2), Some(terms(&["a", "a.b", "a.b.id"])));
    }

    #[test]
    fn repeated_array_paths_are_deduplicated_and_limits_are_unknown() {
        let repeated = format!("{{\"a\":[{}]}}", vec![r#"{"id":1}"#; 1000].join(","));
        let array = root(vec![Some(&repeated)], None);
        assert_eq!(row_terms(&array, 0), Some(terms(&["a", "a[0]", "a[0].id"])));
        assert!(matches!(
            condition("a[0].id"),
            PathCondition::Path { segments, term: encoded, .. }
                if segments == vec![
                    JsonPathSegment::Key("a".into()),
                    JsonPathSegment::Array,
                    JsonPathSegment::Key("id".into()),
                ] && encoded == term("a[99].id")
        ));

        let mut recorded = HashSet::new();
        let mut bytes = 0;
        for index in 0..MAX_ROW_TERMS {
            record_term(&index.to_le_bytes(), &mut recorded, &mut bytes).unwrap();
        }
        assert!(record_term(&0_usize.to_le_bytes(), &mut recorded, &mut bytes).is_some());
        assert!(record_term(&MAX_ROW_TERMS.to_le_bytes(), &mut recorded, &mut bytes).is_none());
        let too_long = "x".repeat(MAX_ROW_TERM_BYTES);
        let json = format!("{{\"{too_long}\":1}}");
        assert_eq!(row_terms(&root(vec![Some(&json)], None), 0), None);
    }

    #[test]
    fn rejects_incomplete_or_unsupported_roots() {
        assert_eq!(row_terms(&root(vec![Some("1")], None), 0), None);
        let original = root(vec![Some(r#"{"cold":{"id":1}}"#)], None);
        let mut fields = original.fields().to_vec();
        fields.push(Arc::new(arrow_schema::Field::new(
            "hot",
            DataType::Int64,
            true,
        )));
        let mut columns = original.columns().to_vec();
        columns.push(Arc::new(Int64Array::from(vec![1])));
        let mixed = StructArray::new(fields.into(), columns, None);
        assert_eq!(row_terms(&mixed, 0), Some(terms(&["cold", "cold.id"])));
        assert_eq!(row_terms(&StructArray::new_empty_fields(1, None), 0), None);
    }

    #[test]
    fn malformed_or_shredded_remainders_are_unknown() {
        let original = root(vec![Some(r#"{"a":1}"#)], None);
        let variant = original
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let mut fields = variant.fields().to_vec();
        fields.push(Arc::new(arrow_schema::Field::new(
            "typed_value",
            DataType::Int64,
            true,
        )));
        let mut columns = variant.columns().to_vec();
        columns.push(Arc::new(Int64Array::from(vec![1])));
        assert_eq!(
            row_terms(
                &root_from_variant(StructArray::new(fields.into(), columns, None)),
                0
            ),
            None
        );

        // A one-byte value whose array header claims a four-byte element count.
        assert_eq!(
            row_terms(&root_from_parts(&[0x01, 0x00, 0x00], &[0xff]), 0),
            None
        );
        // A valid outer object whose only child is the same truncated value.
        assert_eq!(
            row_terms(
                &root_from_parts(
                    &[0x01, 0x01, 0x00, 0x01, b'a'],
                    &[0x02, 0x01, 0x00, 0x00, 0x01, 0xff]
                ),
                0
            ),
            None
        );
        assert_eq!(
            row_terms(&root_from_parts(&[0x01, 0x00, 0x00], &[]), 0),
            None
        );
    }

    #[test]
    fn truncated_remainders_are_unknown_to_the_writer() {
        let cases: [(&[u8], &[u8]); 3] = [
            // A one-byte value whose array header claims a four-byte element count.
            (&[0x01, 0x00, 0x00], &[0xff]),
            // A valid outer object whose only child is the same truncated value.
            (
                &[0x01, 0x01, 0x00, 0x01, b'a'],
                &[0x02, 0x01, 0x00, 0x00, 0x01, 0xff],
            ),
            // Metadata without a header byte.
            (&[], &[0x00]),
        ];
        for (metadata, value) in cases {
            let mut builder = PathIndexBuilder::new(3, 1, None).unwrap();
            assert!(
                builder
                    .push_row(&root_from_parts(metadata, value), 0)
                    .is_none(),
                "{metadata:?}"
            );
        }
    }

    #[test]
    fn deep_chain_is_bounded_before_recursion() {
        // Each level is an object with one field "a" and four-byte offsets.
        let chain = |depth: usize| {
            let mut value = Vec::with_capacity(depth * 11 + 1);
            for level in 0..depth {
                value.extend_from_slice(&[0x0e, 0x01, 0x00]);
                value.extend_from_slice(&0u32.to_le_bytes());
                value.extend_from_slice(&(((depth - level - 1) * 11 + 1) as u32).to_le_bytes());
            }
            value.push(0x00);
            root_from_parts(&[0x01, 0x01, 0x00, 0x01, b'a'], &value)
        };
        assert_eq!(row_terms(&chain(3), 0), Some(terms(&["a", "a.a", "a.a.a"])));
        assert_eq!(row_terms(&chain(100_000), 0), None);
    }

    #[test]
    fn path_index_keeps_the_segment_numbers_of_empty_rows() {
        use index::json_path::{Directory, Edge};

        let root = root(
            vec![
                Some(r#"{"a":{"b":1}}"#),
                Some("{}"),
                None,
                Some(r#"{"a":[{"c":1}]}"#),
            ],
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let mut builder = PathIndexBuilder::new(3, 2, Some(1 << 20)).unwrap();
        for row in 0..4 {
            builder.push_row(&root, row).unwrap();
        }
        assert!(builder.push_row(&root, 4).is_none());
        let blob = builder.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 4).expect("read back the blob");
        let covered = |path: &[Edge<'_>], row: u64| {
            directory
                .lookup(path)
                .expect("the blob answers")
                .iter()
                .any(|range| range.contains(&row))
        };

        let deep = [Edge::Field("a"), Edge::Field("b")];
        assert!(covered(&deep, 0));
        assert!(!covered(&deep, 2));
        assert!(!covered(&deep, 3));
        let element = [Edge::Field("a"), Edge::ArrayElement, Edge::Field("c")];
        assert!(covered(&element, 3));
        assert!(!covered(&element, 0));
        assert!(!covered(&element, 1));
        assert!(
            directory
                .lookup(&[Edge::Field("never")])
                .expect("the blob answers")
                .is_empty()
        );
    }

    #[test]
    fn required_paths_for_null_checks_equality_and_and() {
        let is_not_null = get("$.a.b").is_not_null();
        let equals = get("$.a.b").eq(lit("x"));
        let reverse = lit("x").eq(get("$.a.b"));
        let metadata = metadata();
        let expected = Some(condition("a.b"));
        assert_eq!(
            required_paths(std::slice::from_ref(&is_not_null), &metadata),
            expected
        );
        assert_eq!(
            required_paths(std::slice::from_ref(&equals), &metadata),
            expected
        );
        assert_eq!(required_paths(&[reverse], &metadata), expected);
        assert_eq!(
            required_paths(&[is_not_null.and(equals)], &metadata),
            Some(PathCondition::And(vec![condition("a.b"), condition("a.b")]))
        );
        assert_eq!(
            required_paths(
                &[typed_get("$.a.b", ScalarValue::Int64(None)).eq(lit(42_i64))],
                &metadata
            ),
            expected
        );
    }

    #[test]
    fn filters_are_checked_as_a_whole_with_safe_time_comparisons() {
        let metadata = metadata();
        let good = get("a").is_not_null();
        let expected = Some(condition("a"));
        let timestamp = || lit(ScalarValue::TimestampMillisecond(Some(42), None));
        for time in [
            col("ts").eq(timestamp()),
            col("ts").lt(timestamp()),
            col("ts").lt_eq(timestamp()),
            col("ts").gt(timestamp()),
            col("ts").gt_eq(timestamp()),
            timestamp().lt(col("ts")),
        ] {
            assert_eq!(
                required_paths(&[good.clone(), time.clone()], &metadata),
                expected
            );
            assert_eq!(
                required_paths(&[good.clone().and(time)], &metadata),
                expected
            );
        }
        for unsafe_filter in [
            get("a[").is_not_null(),
            col("other").gt(timestamp()),
            col("ts").gt(lit(42_i64)),
            col("ts").gt(lit(ScalarValue::TimestampSecond(Some(42), None))),
            col("ts").gt(lit(ScalarValue::TimestampMillisecond(None, None))),
            Expr::Cast(Cast::new(Box::new(col("ts")), DataType::Int64)).gt(timestamp()),
        ] {
            assert!(required_paths(&[good.clone(), unsafe_filter], &metadata).is_none());
        }
    }

    #[test]
    fn logical_conditions_keep_or_and_neutral_time_distinct() {
        let metadata = metadata();
        let a = get("a").is_not_null();
        let b = get("b").is_not_null();
        let time = col("ts").gt(lit(ScalarValue::TimestampMillisecond(Some(1), None)));
        let and = PathCondition::And(vec![condition("a"), condition("b")]);
        let or = PathCondition::Or(vec![condition("a"), condition("b")]);
        assert_eq!(
            required_paths(&[a.clone(), b.clone()], &metadata),
            Some(and)
        );
        assert_eq!(
            required_paths(&[a.clone().or(b.clone())], &metadata),
            Some(or.clone())
        );
        assert_eq!(
            required_paths(
                &[a.clone().or(b.clone()).and(get("c").is_not_null())],
                &metadata
            ),
            Some(PathCondition::And(vec![or, condition("c")]))
        );
        assert_eq!(
            required_paths(&[a.clone().or(time.clone())], &metadata),
            None
        );
        assert_eq!(
            required_paths(&[time.clone().or(a.clone())], &metadata),
            None
        );
        assert_eq!(
            required_paths(&[a.clone().or(time), b], &metadata),
            Some(condition("b"))
        );
        assert_eq!(
            required_paths(&[a.or(get("bad[").is_not_null())], &metadata),
            None
        );
    }

    #[test]
    fn unsupported_predicates_do_not_hide_invalid_conjuncts() {
        let good = get("a").is_not_null();
        let invalid = get("a[").is_not_null();
        let cast = Expr::Cast(Cast::new(Box::new(get("a")), DataType::Int64)).is_not_null();
        let null = get("a").eq(Expr::Literal(ScalarValue::Utf8(None), None));
        for expr in [
            invalid.clone(),
            good.clone().and(invalid),
            Expr::Not(Box::new(good.clone())),
            good.clone().and(cast),
            null,
            get("a").eq(lit(42_i64)),
            get("a[*].id").is_not_null(),
            get("a[0,1].id").is_not_null(),
            get("a[0 to 2].id").is_not_null(),
            get("a[last].id").is_not_null(),
            get("a.*").is_not_null(),
            get("$").is_not_null(),
            get(JSON2_REMAINDER_FIELD_NAME).is_not_null(),
            col("j").is_not_null(),
        ] {
            assert!(
                required_paths(std::slice::from_ref(&expr), &metadata()).is_none(),
                "{expr:?}"
            );
        }
    }
}
