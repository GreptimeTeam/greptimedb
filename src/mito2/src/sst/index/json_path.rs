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

mod scan;

use arrow_schema::DataType;
use common_base::range_read::RangeReader;
use common_query::json_get::{self, JsonPathSegment};
use datafusion_expr::expr::BinaryExpr;
use datafusion_expr::{Expr, Operator};
use datatypes::arrow::array::{Array, BinaryArray, BinaryViewArray, LargeBinaryArray, StructArray};
use datatypes::data_type::DataType as _;
use datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME;
use index::json_path::{AbandonReason, Builder, Directory, Edge};
#[cfg(test)]
use parquet::variant::Variant;
use parquet::variant::VariantType;
use puffin::puffin_manager::{PuffinManager, PuffinReader};
#[cfg(test)]
use std::collections::HashSet;
use store_api::metadata::RegionMetadata;

use crate::sst::file::FileHandle;
use crate::sst::index::puffin_manager::SstPuffinManager;

/// The largest JSON path index blob the reader loads in one piece.
pub(crate) const MAX_WHOLE_BLOB_BYTES: u64 = 64 * 1024 * 1024;

const MAX_PATH_DEPTH: usize = 128;
#[cfg(test)]
const MAX_ROW_TERMS: usize = 65_536;
const MAX_ROW_TERM_BYTES: usize = 4 * 1024 * 1024;
const MAX_ROW_VISITS: usize = 1_000_000;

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
    // Input rows already indexed but not yet written to this output SST.
    pending_rows: std::ops::Range<usize>,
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
        Some(Self {
            builder,
            pending_rows: 0..0,
        })
    }

    /// Import an aligned prefix only. The last input may end mid-segment: subsequent
    /// rows are registered normally in that same segment. On a failed import the
    /// caller discards this scratch builder before consuming any output rows.
    pub(crate) async fn import_prefix(
        &mut self,
        column_id: u32,
        granularity: u32,
        inputs: &[FileHandle],
        manager: &SstPuffinManager,
    ) -> Option<()> {
        for input in inputs {
            let meta = input.meta_ref();
            if !self.pending_rows.end.is_multiple_of(granularity as usize)
                || !meta.json_path_set_bloom_columns.contains(&column_id)
                || meta.index_file_size == 0
            {
                break;
            }
            let blob = manager
                .reader(&input.index_id())
                .await
                .ok()?
                .with_file_size_hint(Some(meta.index_file_size))
                .blob(&blob_key(column_id))
                .await
                .ok()?
                .reader()
                .await
                .ok()?;
            let size = blob.metadata().await.ok()?.content_length;
            if !(1..=MAX_WHOLE_BLOB_BYTES).contains(&size) {
                return None;
            }
            let bytes = blob.read(0..size).await.ok()?;
            if bytes.len() as u64 != size {
                return None;
            }
            let directory = Directory::parse(&bytes, column_id, meta.num_rows)?;
            self.import(&directory, input.num_rows())?;
        }
        Some(())
    }

    fn import(&mut self, directory: &Directory<'_>, rows: usize) -> Option<()> {
        self.builder.append_directory(directory).then_some(())?;
        self.pending_rows.end = self.pending_rows.end.checked_add(rows)?;
        Some(())
    }

    pub(crate) fn consume_prefix(&mut self, rows: usize) -> usize {
        let consumed = rows.min(self.pending_rows.len());
        self.pending_rows.start += consumed;
        consumed
    }

    /// Resolve Arrow columns once per batch. A row without a key still advances
    /// the segment position. Unknown structure invalidates the entire column.
    pub(crate) fn push_rows(
        &mut self,
        root: &StructArray,
        rows: std::ops::Range<usize>,
    ) -> Option<()> {
        if rows.end > root.len() {
            return None;
        }
        let remainder = remainder_root(root)?;
        let metadata = remainder.column_by_name("metadata")?.as_ref();
        let value = remainder.column_by_name("value")?.as_ref();
        let mut cache = EdgeCache([None; EDGE_CACHE_SLOTS]);
        let mut dictionaries = scan::MetadataCache::default();
        for row in rows {
            if !root.is_null(row) && !remainder.is_null(row) {
                scan::scan(
                    binary_value(metadata, row)?,
                    binary_value(value, row)?,
                    &mut self.builder,
                    &mut cache,
                    &mut dictionaries,
                )?;
            }
            self.builder.finish_row().then_some(())?;
        }
        Some(())
    }

    #[cfg(test)]
    fn push_row(&mut self, root: &StructArray, row: usize) -> Option<()> {
        self.push_rows(root, row..row.checked_add(1)?)
    }

    /// Returns the serialized index. Without it the caller writes no blob and publishes
    /// nothing for this column.
    pub(crate) fn finish(self) -> Option<Vec<u8>> {
        if !self.pending_rows.is_empty() {
            // The writer rolled over inside the imported prefix. No row has been
            // registered manually yet, so the consumed offset is the output length.
            return self.builder.finish_prefix(self.pending_rows.start as u64);
        }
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
        Self {
            builder,
            pending_rows: 0..0,
        }
    }
}

const EDGE_CACHE_BITS: u32 = 6;
const EDGE_CACHE_SLOTS: usize = 1 << EDGE_CACHE_BITS;

/// Direct-mapped hints for edges already registered in this batch. Dictionary
/// ids are local to a Variant and only select a slot: the name, parent and
/// segment must all match before we can skip registration.
struct EdgeCache<'a>([Option<SeenEdge<'a>>; EDGE_CACHE_SLOTS]);

#[derive(Clone, Copy)]
struct SeenEdge<'a> {
    name: &'a str,
    parent: u32,
    segment: u32,
    node: u32,
}

impl<'a> EdgeCache<'a> {
    fn field(
        &mut self,
        builder: &mut Builder,
        parent: u32,
        id: usize,
        name: &'a str,
    ) -> Option<u32> {
        let segment = builder.current_segment()?;
        let slot = &mut self.0[edge_slot(parent, id)];
        if let Some(hit) = slot
            && hit.parent == parent
            && hit.segment == segment
            && hit.name == name
        {
            return Some(hit.node);
        }
        let node = builder.child(parent, Edge::Field(name))?;
        *slot = Some(SeenEdge {
            name,
            parent,
            segment,
            node,
        });
        Some(node)
    }
}

/// Selects the [`EdgeCache`] slot of one field edge.
///
/// Dictionary ids and parent node ids both start at zero and grow sequentially,
/// so `id ^ parent` maps common pairs such as the root's second field and the
/// first field of node one to the same slot. Hashing the two halves together
/// disperses them; the cache still verifies the full key on every hit.
fn edge_slot(parent: u32, id: usize) -> usize {
    let key = (u64::from(parent) << 32) | u64::from(id as u32);
    let mixed = key.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (mixed >> (64 - EDGE_CACHE_BITS)) as usize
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

    fn root_from_rows(rows: &[(&[u8], &[u8])]) -> StructArray {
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
        let metadata: Vec<Option<&[u8]>> =
            rows.iter().map(|(metadata, _)| Some(*metadata)).collect();
        let value: Vec<Option<&[u8]>> = rows.iter().map(|(_, value)| Some(*value)).collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(BinaryViewArray::from(metadata)),
            Arc::new(BinaryViewArray::from(value)),
        ];
        root_from_variant(StructArray::new(fields, columns, None))
    }

    fn root_from_parts(metadata: &[u8], value: &[u8]) -> StructArray {
        root_from_rows(&[(metadata, value)])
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
        let deep = chain(100_000);
        assert_eq!(row_terms(&deep, 0), None);
        assert!(
            PathIndexBuilder::new(3, 1, None)
                .unwrap()
                .push_row(&deep, 0)
                .is_none()
        );
    }

    #[test]
    fn structural_scan_matches_variant_walk_for_wide_objects_and_lists() {
        use index::json_path::Edge::{ArrayElement, Field};

        // Cross the one-byte element count, field id and offset boundaries.
        let fields = (0..300)
            .rev()
            .map(|i| format!(r#""field{i}":{{"leaf":[null,true,1.5]}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let list = (0..300)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let json = format!(
            r#"{{{fields},"list":[{list},{{"tail":"{}"}}]}}"#,
            "x".repeat(1024)
        );
        let data = root(vec![Some(&json)], None);
        let expected = row_terms(&data, 0).unwrap();
        let mut builder = PathIndexBuilder::new(3, 1, None).unwrap();
        builder.push_rows(&data, 0..1).unwrap();
        let blob = builder.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 1).unwrap();
        let check = |edges: &[Edge<'_>]| {
            let mut key = Vec::new();
            for edge in edges {
                match edge {
                    Field(name) => append_key(&mut key, name).unwrap(),
                    ArrayElement => append_array(&mut key).unwrap(),
                }
            }
            assert_eq!(
                expected.contains(&key),
                !directory.lookup(edges).unwrap().is_empty()
            );
        };
        for i in 0..=300 {
            let name = format!("field{i}");
            check(&[Field(&name)]);
            check(&[Field(&name), Field("leaf"), ArrayElement]);
        }
        check(&[Field("list"), ArrayElement, Field("tail")]);
    }

    #[test]
    fn batch_cache_distinguishes_names_parents_and_segments() {
        let data = root(
            vec![
                Some(r#"{"a":{"x":1},"b":{"x":2}}"#),
                Some(r#"{"z":{"y":true}}"#),
                Some(r#"{"z":{"y":null}}"#),
                Some(r#"{"a":{"x":[]}}"#),
                Some(r#"{"a":{"x":[{"k":0},null,{"k":1}]}}"#),
            ],
            None,
        );
        let mut batch = PathIndexBuilder::new(3, 2, None).unwrap();
        batch.push_rows(&data, 0..data.len()).unwrap();
        let blob = batch.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 5).unwrap();
        let has = |path: &[Edge<'_>], row| {
            directory
                .lookup(path)
                .unwrap()
                .iter()
                .any(|range| range.contains(&row))
        };
        use index::json_path::Edge::{ArrayElement, Field};
        assert!(has(&[Field("a"), Field("x")], 0));
        assert!(has(&[Field("b"), Field("x")], 0));
        assert!(has(&[Field("z"), Field("y")], 1));
        assert!(has(&[Field("z"), Field("y")], 2));
        assert!(!has(&[Field("a"), Field("x"), ArrayElement], 3));
        assert!(has(&[Field("a"), Field("x"), ArrayElement, Field("k")], 4));
    }

    #[test]
    fn batch_reuses_only_equal_validated_dictionaries() {
        // Both dictionaries store field id 0 under a different name: equal
        // bytes within a pair should reuse the validated dictionary, while a
        // dictionary switch must resolve the new name rather than reuse the old.
        const A: &[u8] = &[0x01, 0x01, 0x00, 0x01, b'a'];
        const B: &[u8] = &[0x01, 0x01, 0x00, 0x01, b'b'];
        // An object with one field id 0 whose value is Variant null.
        const VALUE: &[u8] = &[0x02, 0x01, 0x00, 0x00, 0x01, 0x00];

        let data = root_from_rows(&[(A, VALUE), (A, VALUE), (B, VALUE), (B, VALUE)]);
        let mut builder = PathIndexBuilder::new(3, 1, None).unwrap();
        builder.push_rows(&data, 0..4).unwrap();
        let blob = builder.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 4).unwrap();
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]).unwrap(),
            std::iter::once(0..2).collect::<Vec<_>>()
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("b")]).unwrap(),
            std::iter::once(2..4).collect::<Vec<_>>()
        );
    }

    #[test]
    fn malformed_metadata_is_rejected_with_a_cached_dictionary() {
        const VALID: &[u8] = &[0x01, 0x01, 0x00, 0x01, b'a'];
        // An object with one field id 0 whose value is Variant null.
        const VALUE: &[u8] = &[0x02, 0x01, 0x00, 0x00, 0x01, 0x00];
        let malformed: [&[u8]; 4] = [
            // Unsupported metadata version.
            &[0xff],
            // Missing the final offset and the string bytes.
            &[0x01, 0x01, 0x00],
            // Shallow parsing accepts the offsets, but full validation
            // rejects the non-UTF-8 dictionary entry.
            &[0x01, 0x01, 0x00, 0x01, 0xff],
            // Offsets are not strictly increasing.
            &[0x01, 0x02, 0x00, 0x01, 0x01, b'a', b'b'],
        ];
        for metadata in malformed {
            // A malformed row after a valid cached dictionary still fails.
            let data = root_from_rows(&[(VALID, VALUE), (metadata, VALUE)]);
            let mut builder = PathIndexBuilder::new(3, 1, None).unwrap();
            assert!(builder.push_rows(&data, 0..2).is_none(), "{metadata:?}");
            // A malformed first row never reaches the cache.
            let data = root_from_rows(&[(metadata, VALUE)]);
            let mut builder = PathIndexBuilder::new(3, 1, None).unwrap();
            assert!(builder.push_rows(&data, 0..1).is_none(), "{metadata:?}");
        }
    }

    #[test]
    fn edge_cache_slots_disperse_parent_and_field_ids() {
        // These pairs shared a slot under `id ^ parent`.
        assert_ne!(edge_slot(0, 1), edge_slot(1, 0));
        assert_ne!(edge_slot(0, 0), edge_slot(1, 1));
        let slots = (0..8u32)
            .flat_map(|parent| (0..8usize).map(move |id| edge_slot(parent, id)))
            .collect::<HashSet<_>>();
        assert!(slots.len() >= 24, "{}", slots.len());
    }

    #[test]
    fn edge_cache_checks_full_key_under_slot_reuse() {
        let mut builder = Builder::new(3, 1, usize::MAX).unwrap();
        let mut cache = EdgeCache([None; EDGE_CACHE_SLOTS]);
        let root_a = cache.field(&mut builder, 0, 1, "a").unwrap();
        let nested_b = cache.field(&mut builder, root_a, 0, "b").unwrap();
        assert_ne!(root_a, nested_b);
        // Same parent and id, different name, must not hit the cached "a".
        let root_c = cache.field(&mut builder, 0, 1, "c").unwrap();
        assert_ne!(root_c, root_a);
        assert_eq!(cache.field(&mut builder, 0, 1, "a").unwrap(), root_a);
        assert_eq!(cache.field(&mut builder, root_a, 0, "b").unwrap(), nested_b);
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
    fn imported_prefix_handles_rollover_and_shares_the_last_segment() {
        let data = root(
            vec![Some(r#"{"a":1}"#), Some("{}"), Some(r#"{"b":1}"#)],
            None,
        );
        let mut source = PathIndexBuilder::new(3, 2, None).unwrap();
        source.push_row(&data, 0).unwrap();
        source.push_row(&data, 1).unwrap();
        source.push_row(&data, 2).unwrap();
        let blob = source.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 3).unwrap();
        let imported = || {
            let mut builder = PathIndexBuilder::new(3, 2, None).unwrap();
            builder.import(&directory, 3).unwrap();
            builder
        };
        let mut short = imported();
        assert_eq!(short.consume_prefix(2), 2);
        let short_blob = short.finish().unwrap();
        let short = Directory::parse(&short_blob, 3, 2).unwrap();
        assert!(short.lookup(&[Edge::Field("b")]).unwrap().is_empty());
        assert!(!short.lookup(&[Edge::Field("a")]).unwrap().is_empty());

        let mut mixed = imported();
        assert_eq!(mixed.consume_prefix(2), 2);
        assert_eq!(mixed.consume_prefix(3), 1);
        mixed.push_row(&data, 0).unwrap();
        mixed.push_row(&data, 1).unwrap();
        let blob = mixed.finish().unwrap();
        let directory = Directory::parse(&blob, 3, 5).unwrap();
        assert_eq!(
            directory.lookup(&[Edge::Field("b")]).unwrap(),
            std::iter::once(2..4).collect::<Vec<_>>()
        );
        assert!(
            directory
                .lookup(&[Edge::Field("a")])
                .unwrap()
                .iter()
                .any(|r| r.contains(&3))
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
