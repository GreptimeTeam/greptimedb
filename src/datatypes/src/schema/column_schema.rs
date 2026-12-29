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

use std::collections::HashMap;
use std::str::FromStr;
use std::{fmt, mem};

use arrow::array::new_null_array;
use arrow::datatypes::Field;
use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType,
};
use common_base::readable_size::ReadableSize;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, ensure};
use sqlparser_derive::{Visit, VisitMut};

use crate::data_type::{ConcreteDataType, DataType};
use crate::error::{
    self, ArrowMetadataSnafu, Error, InvalidFulltextOptionSnafu, ParseExtendedTypeSnafu, Result,
};
use crate::extension::json::Json2ExtensionType;
use crate::schema::TYPE_KEY;
use crate::schema::constraint::ColumnDefaultConstraint;
#[cfg(feature = "enterprise")]
use crate::schema::sketch::{HllOptions, KllOptions, MgOptions};
use crate::types::json_type::{JsonStringEncoding, JsonType};
use crate::value::Value;
use crate::vectors::json::builder::JsonVectorBuilder;
use crate::vectors::json::json2_physical_data_type_with_strings;
use crate::vectors::{Helper, MutableVector, UInt32Vector, VectorRef};

pub type Metadata = HashMap<String, String>;

/// Key used to store whether the column is time index in arrow field's metadata.
pub const TIME_INDEX_KEY: &str = "greptime:time_index";
/// Key used to store whether the column carries the metric name of each row in arrow field's
/// metadata.
///
/// A PromQL result normally carries one metric name for the whole response, which the response
/// layer derives from the statement. A native set operator reports the series of both operands, so
/// its rows carry the name of the side each one came from, and that name is a column of the plan.
/// This declaration is what says a column is that name rather than an ordinary label; a column's
/// name cannot say it, because a label an operation generates may legitimately be called
/// `__name__`.
pub const METRIC_NAME_KEY: &str = "greptime:metric_name";
pub const COMMENT_KEY: &str = "greptime:storage:comment";
/// Key used to store default constraint in arrow field's metadata.
const DEFAULT_CONSTRAINT_KEY: &str = "greptime:default_constraint";
/// Key used to store fulltext options in arrow field's metadata.
pub const FULLTEXT_KEY: &str = "greptime:fulltext";
/// Key used to store whether the column has inverted index in arrow field's metadata.
pub const INVERTED_INDEX_KEY: &str = "greptime:inverted_index";
/// Key used to store skip options in arrow field's metadata.
pub const SKIPPING_INDEX_KEY: &str = "greptime:skipping_index";
/// Key used to store JSON2 path index options in arrow field's metadata.
pub const PATH_INDEX_KEY: &str = "greptime:path_index";
/// Key used to store SST compression options in arrow field's metadata.
pub const COMPRESSION_KEY: &str = "greptime:compression";
/// Key used to store HLL options in arrow field's metadata.
pub const HLL_KEY: &str = "greptime:hll";
/// Key used to store KLL options in arrow field's metadata.
pub const KLL_KEY: &str = "greptime:kll";
/// Key used to store MG options in arrow field's metadata.
pub const MG_KEY: &str = "greptime:mg";

/// Keys used in fulltext options
pub const COLUMN_FULLTEXT_CHANGE_OPT_KEY_ENABLE: &str = "enable";
pub const COLUMN_FULLTEXT_OPT_KEY_ANALYZER: &str = "analyzer";
pub const COLUMN_FULLTEXT_OPT_KEY_CASE_SENSITIVE: &str = "case_sensitive";
pub const COLUMN_FULLTEXT_OPT_KEY_BACKEND: &str = "backend";
pub const COLUMN_FULLTEXT_OPT_KEY_GRANULARITY: &str = "granularity";
pub const COLUMN_FULLTEXT_OPT_KEY_FALSE_POSITIVE_RATE: &str = "false_positive_rate";
pub const COLUMN_FULLTEXT_OPT_KEY_POSITIONS: &str = "positions";

/// Keys used in SKIPPING index options
pub const COLUMN_SKIPPING_INDEX_OPT_KEY_GRANULARITY: &str = "granularity";
pub const COLUMN_SKIPPING_INDEX_OPT_KEY_FALSE_POSITIVE_RATE: &str = "false_positive_rate";
pub const COLUMN_SKIPPING_INDEX_OPT_KEY_TYPE: &str = "type";

/// Keys used in compression options
pub const COLUMN_COMPRESSION_OPT_KEY_TYPE: &str = "type";
pub const COLUMN_COMPRESSION_OPT_KEY_LEVEL: &str = "level";
pub const COLUMN_COMPRESSION_OPT_KEY_PAGE_SIZE: &str = "page_size";
pub const COLUMN_COMPRESSION_OPT_KEY_ENCODING: &str = "encoding";

pub const DEFAULT_GRANULARITY: u32 = 10240;

pub const DEFAULT_FALSE_POSITIVE_RATE: f64 = 0.01;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PathIndexOptions {
    granularity: u32,
}

/// Schema of a column, used as an immutable struct.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    pub data_type: ConcreteDataType,
    is_nullable: bool,
    is_time_index: bool,
    default_constraint: Option<ColumnDefaultConstraint>,
    metadata: Metadata,
}

impl fmt::Debug for ColumnSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {} {}",
            self.name,
            self.data_type,
            if self.is_nullable { "null" } else { "not null" },
        )?;

        if self.is_time_index {
            write!(f, " time_index")?;
        }

        // Add default constraint if present
        if let Some(default_constraint) = &self.default_constraint {
            write!(f, " default={:?}", default_constraint)?;
        }

        // Add metadata if present
        if !self.metadata.is_empty() {
            write!(f, " metadata={:?}", self.metadata)?;
        }

        Ok(())
    }
}

impl ColumnSchema {
    pub fn new<T: Into<String>>(
        name: T,
        data_type: ConcreteDataType,
        is_nullable: bool,
    ) -> ColumnSchema {
        ColumnSchema {
            name: name.into(),
            data_type,
            is_nullable,
            is_time_index: false,
            default_constraint: None,
            metadata: Metadata::new(),
        }
    }

    /// Creates a mutable vector using this column's extension metadata.
    pub fn create_mutable_vector(&self, capacity: usize) -> Box<dyn MutableVector> {
        self.create_vector_with_json_strings(capacity, JsonStringEncoding::Utf8View)
    }

    /// Materialize JSON2 strings directly in the representation retained by the memtable.
    pub fn create_mutable_vector_for_write(&self, capacity: usize) -> Box<dyn MutableVector> {
        self.create_vector_with_json_strings(capacity, JsonStringEncoding::Utf8)
    }

    /// Returns the JSON2 extension if this is a JSON2 column with layout version 2.
    pub fn json2_v2_extension(&self) -> Option<Json2ExtensionType> {
        if !self.data_type.is_json2() {
            return None;
        }
        self.extension_type::<Json2ExtensionType>()
            .ok()
            .flatten()
            .filter(|ext| ext.metadata().is_version_2())
    }

    fn create_vector_with_json_strings(
        &self,
        capacity: usize,
        strings: JsonStringEncoding,
    ) -> Box<dyn MutableVector> {
        let Some(json) = self.data_type.as_json().filter(|ty| ty.is_json2()) else {
            return self.data_type.create_mutable_vector(capacity);
        };
        Box::new(self.json2_builder(json, capacity, strings))
    }

    fn json2_builder(
        &self,
        json: &JsonType,
        capacity: usize,
        strings: JsonStringEncoding,
    ) -> JsonVectorBuilder {
        if let Some(extension) = self.json2_v2_extension() {
            JsonVectorBuilder::with_settings(
                extension.metadata().json_settings(),
                capacity,
                strings,
            )
        } else {
            JsonVectorBuilder::new(json.native_type().clone(), capacity, strings)
        }
    }

    #[inline]
    pub fn is_time_index(&self) -> bool {
        self.is_time_index
    }

    #[inline]
    pub fn is_nullable(&self) -> bool {
        self.is_nullable
    }

    #[inline]
    pub fn default_constraint(&self) -> Option<&ColumnDefaultConstraint> {
        self.default_constraint.as_ref()
    }

    /// Check if the default constraint is a impure function.
    pub fn is_default_impure(&self) -> bool {
        self.default_constraint
            .as_ref()
            .map(|c| c.is_function())
            .unwrap_or(false)
    }

    #[inline]
    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    #[inline]
    pub fn mut_metadata(&mut self) -> &mut Metadata {
        &mut self.metadata
    }

    /// Retrieve the column comment
    pub fn column_comment(&self) -> Option<&String> {
        self.metadata.get(COMMENT_KEY)
    }

    pub fn with_time_index(mut self, is_time_index: bool) -> Self {
        self.is_time_index = is_time_index;
        if is_time_index {
            let _ = self
                .metadata
                .insert(TIME_INDEX_KEY.to_string(), "true".to_string());
        } else {
            let _ = self.metadata.remove(TIME_INDEX_KEY);
        }
        self
    }

    /// Returns the estimated memory footprint of this schema.
    pub fn estimated_size(&self) -> usize {
        mem::size_of_val(self) - mem::size_of_val(&self.data_type)
            + self.data_type.as_arrow_type().size()
            + self.name.capacity()
            + self
                .default_constraint
                .as_ref()
                .map(column_default_constraint_size)
                .unwrap_or_default()
            + metadata_size(&self.metadata)
    }

    /// Set the inverted index for the column.
    /// Similar to [with_inverted_index] but don't take the ownership.
    ///
    /// [with_inverted_index]: Self::with_inverted_index
    pub fn set_inverted_index(&mut self, value: bool) {
        match value {
            true => {
                self.metadata
                    .insert(INVERTED_INDEX_KEY.to_string(), value.to_string());
            }
            false => {
                self.metadata.remove(INVERTED_INDEX_KEY);
            }
        }
    }

    /// Set the inverted index for the column.
    /// Similar to [set_inverted_index] but take the ownership and return a owned value.
    ///
    /// [set_inverted_index]: Self::set_inverted_index
    pub fn with_inverted_index(mut self, value: bool) -> Self {
        self.set_inverted_index(value);
        self
    }

    pub fn is_inverted_indexed(&self) -> bool {
        self.metadata
            .get(INVERTED_INDEX_KEY)
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    }

    /// Whether this column carries the metric name of its row.
    ///
    /// See [METRIC_NAME_KEY] for what a producer declares and the response layer that reads it.
    pub fn is_metric_name(&self) -> bool {
        self.metadata
            .get(METRIC_NAME_KEY)
            .map(|value| value.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    }

    /// Marks this column as carrying the metric name of its row, or clears the mark.
    pub fn with_metric_name(mut self, is_metric_name: bool) -> Self {
        if is_metric_name {
            let _ = self
                .metadata
                .insert(METRIC_NAME_KEY.to_string(), "true".to_string());
        } else {
            let _ = self.metadata.remove(METRIC_NAME_KEY);
        }
        self
    }

    pub fn is_fulltext_indexed(&self) -> bool {
        self.fulltext_options()
            .unwrap_or_default()
            .map(|option| option.enable)
            .unwrap_or_default()
    }

    pub fn is_skipping_indexed(&self) -> bool {
        self.skipping_index_options().unwrap_or_default().is_some()
    }

    pub fn has_inverted_index_key(&self) -> bool {
        self.metadata.contains_key(INVERTED_INDEX_KEY)
    }

    /// Set default constraint.
    ///
    /// If a default constraint exists for the column, this method will
    /// validate it against the column's data type and nullability.
    pub fn with_default_constraint(
        mut self,
        default_constraint: Option<ColumnDefaultConstraint>,
    ) -> Result<Self> {
        if let Some(constraint) = &default_constraint {
            constraint.validate(&self.data_type, self.is_nullable)?;
        }

        self.default_constraint = default_constraint;
        Ok(self)
    }

    /// Set the nullablity to `true` of the column.
    /// Similar to [set_nullable] but take the ownership and return a owned value.
    ///
    /// [set_nullable]: Self::set_nullable
    pub fn with_nullable_set(mut self) -> Self {
        self.is_nullable = true;
        self
    }

    /// Set the nullability to `true` of the column.
    /// Similar to [with_nullable_set] but don't take the ownership
    ///
    /// [with_nullable_set]: Self::with_nullable_set
    pub fn set_nullable(&mut self) {
        self.is_nullable = true;
    }

    /// Set the `is_time_index` to `true` of the column.
    /// Similar to [with_time_index] but don't take the ownership.
    ///
    /// [with_time_index]: Self::with_time_index
    pub fn set_time_index(&mut self) {
        self.is_time_index = true;
    }

    /// Creates a new [`ColumnSchema`] with given metadata.
    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Creates a vector with default value for this column.
    ///
    /// If the column is `NOT NULL` but doesn't has `DEFAULT` value supplied, returns `Ok(None)`.
    pub fn create_default_vector(&self, num_rows: usize) -> Result<Option<VectorRef>> {
        match &self.default_constraint {
            Some(c) => c
                .create_default_vector(&self.data_type, self.is_nullable, num_rows)
                .map(Some),
            None => {
                if self.is_nullable {
                    // No default constraint, use null as default value.
                    // TODO(yingwen): Use NullVector once it supports setting logical type.
                    ColumnDefaultConstraint::null_value()
                        .create_default_vector(&self.data_type, self.is_nullable, num_rows)
                        .map(Some)
                } else {
                    Ok(None)
                }
            }
        }
    }

    /// Build JSON2 defaults with the same layout and encoding as supplied rows.
    pub fn create_default_vector_for_write(&self, num_rows: usize) -> Result<Option<VectorRef>> {
        let Some(json) = self.data_type.as_json().filter(|ty| ty.is_json2()) else {
            return self.create_default_vector(num_rows);
        };
        let Some(value) = self.create_default()? else {
            return Ok(None);
        };

        let strings = JsonStringEncoding::Utf8;
        if matches!(value, Value::Null) {
            // SQL NULL has no paths to infer, but V2 still needs its hints and remainder.
            let ty = match self.json2_v2_extension() {
                Some(ext) => {
                    json2_physical_data_type_with_strings(ext.metadata().json_settings(), strings)
                }
                None => json.native_type().arrow_type_with_strings(strings),
            };
            return Helper::try_into_vector(new_null_array(&ty, num_rows)).map(Some);
        }

        // Infer and encode the constant once, then repeat its physical representation.
        let mut builder = self.json2_builder(json, 1, strings);
        builder.try_push_value_ref(&value.as_value_ref())?;
        let vector = builder.try_build()?;
        if num_rows == 1 {
            return Ok(Some(vector));
        }
        vector
            .take(&UInt32Vector::from_vec(vec![0; num_rows]))
            .map(Some)
    }

    /// Creates a vector for padding.
    ///
    /// This method always returns a vector since it uses [DataType::default_value]
    /// to fill the vector. Callers should only use the created vector for padding
    /// and never read its content.
    pub fn create_default_vector_for_padding(&self, num_rows: usize) -> VectorRef {
        let padding_value = if self.is_nullable {
            Value::Null
        } else {
            // If the column is not null, use the data type's default value as it is
            // more efficient to acquire.
            self.data_type.default_value()
        };
        let value_ref = padding_value.as_value_ref();
        let mut mutable_vector = self.data_type.create_mutable_vector(num_rows);
        for _ in 0..num_rows {
            mutable_vector.push_value_ref(&value_ref);
        }
        mutable_vector.to_vector()
    }

    /// Creates a default value for this column.
    ///
    /// If the column is `NOT NULL` but doesn't has `DEFAULT` value supplied, returns `Ok(None)`.
    pub fn create_default(&self) -> Result<Option<Value>> {
        match &self.default_constraint {
            Some(c) => c
                .create_default(&self.data_type, self.is_nullable)
                .map(Some),
            None => {
                if self.is_nullable {
                    // No default constraint, use null as default value.
                    ColumnDefaultConstraint::null_value()
                        .create_default(&self.data_type, self.is_nullable)
                        .map(Some)
                } else {
                    Ok(None)
                }
            }
        }
    }

    /// Creates an impure default value for this column, only if it have a impure default constraint.
    /// Otherwise, returns `Ok(None)`.
    pub fn create_impure_default(&self) -> Result<Option<Value>> {
        match &self.default_constraint {
            Some(c) => c.create_impure_default(&self.data_type),
            None => Ok(None),
        }
    }

    /// Retrieves the fulltext options for the column.
    pub fn fulltext_options(&self) -> Result<Option<FulltextOptions>> {
        match self.metadata.get(FULLTEXT_KEY) {
            None => Ok(None),
            Some(json) => {
                let options =
                    serde_json::from_str(json).context(error::DeserializeSnafu { json })?;
                Ok(Some(options))
            }
        }
    }

    pub fn with_fulltext_options(mut self, options: FulltextOptions) -> Result<Self> {
        self.metadata.insert(
            FULLTEXT_KEY.to_string(),
            serde_json::to_string(&options).context(error::SerializeSnafu)?,
        );
        Ok(self)
    }

    pub fn set_fulltext_options(&mut self, options: &FulltextOptions) -> Result<()> {
        self.metadata.insert(
            FULLTEXT_KEY.to_string(),
            serde_json::to_string(options).context(error::SerializeSnafu)?,
        );
        Ok(())
    }

    /// Retrieves the skipping index options for the column.
    pub fn skipping_index_options(&self) -> Result<Option<SkippingIndexOptions>> {
        match self.metadata.get(SKIPPING_INDEX_KEY) {
            None => Ok(None),
            Some(json) => {
                let options =
                    serde_json::from_str(json).context(error::DeserializeSnafu { json })?;
                Ok(Some(options))
            }
        }
    }

    pub fn with_skipping_options(mut self, options: SkippingIndexOptions) -> Result<Self> {
        self.metadata.insert(
            SKIPPING_INDEX_KEY.to_string(),
            serde_json::to_string(&options).context(error::SerializeSnafu)?,
        );
        Ok(self)
    }

    pub fn set_skipping_options(&mut self, options: &SkippingIndexOptions) -> Result<()> {
        self.metadata.insert(
            SKIPPING_INDEX_KEY.to_string(),
            serde_json::to_string(options).context(error::SerializeSnafu)?,
        );
        Ok(())
    }

    pub fn unset_skipping_options(&mut self) -> Result<()> {
        self.metadata.remove(SKIPPING_INDEX_KEY);
        Ok(())
    }

    /// Only granularity configures the path index; other returned fields are compatibility defaults.
    pub fn path_index_options(&self) -> Result<Option<SkippingIndexOptions>> {
        let Some(json) = self.metadata.get(PATH_INDEX_KEY) else {
            return Ok(None);
        };
        ensure!(
            json.trim_start().starts_with('{'),
            error::InvalidSkippingIndexOptionSnafu {
                msg: format!(
                    "invalid path index metadata for column {}: expected an object",
                    self.name
                ),
            }
        );
        let options: PathIndexOptions = serde_json::from_str(json).map_err(|e| {
            error::InvalidSkippingIndexOptionSnafu {
                msg: format!("invalid path index metadata for column {}: {e}", self.name),
            }
            .build()
        })?;
        self.validate_path_index_granularity(options.granularity)?;
        Ok(Some(SkippingIndexOptions {
            granularity: options.granularity,
            ..Default::default()
        }))
    }

    pub fn with_path_index_options(mut self, options: SkippingIndexOptions) -> Result<Self> {
        self.set_path_index_options(&options)?;
        Ok(self)
    }

    /// Sets path granularity; compatibility fields must retain their default values.
    pub fn set_path_index_options(&mut self, options: &SkippingIndexOptions) -> Result<()> {
        self.validate_path_index_granularity(options.granularity)?;
        ensure!(
            options.false_positive_rate_in_10000
                == SkippingIndexOptions::default().false_positive_rate_in_10000
                && options.index_type == SkippingIndexType::default(),
            error::InvalidSkippingIndexOptionSnafu {
                msg: "PATHS INDEX backend options are not configurable".to_string(),
            }
        );
        let json = serde_json::to_string(&PathIndexOptions {
            granularity: options.granularity,
        })
        .context(error::SerializeSnafu)?;
        self.metadata.insert(PATH_INDEX_KEY.to_string(), json);
        Ok(())
    }

    fn validate_path_index_granularity(&self, granularity: u32) -> Result<()> {
        ensure!(
            self.data_type.is_json2(),
            error::InvalidSkippingIndexOptionSnafu {
                msg: format!(
                    "path index requires a JSON2 column, but column {} is {}",
                    self.name, self.data_type
                ),
            }
        );
        ensure!(
            granularity > 0,
            error::InvalidSkippingIndexOptionSnafu {
                msg: format!("Invalid granularity: {granularity}, expected: positive integer"),
            }
        );
        Ok(())
    }

    /// Retrieves independently enabled HLL options, validating stored parameters.
    #[cfg(feature = "enterprise")]
    pub fn hll_options(&self) -> Result<Option<HllOptions>> {
        self.metadata
            .get(HLL_KEY)
            .map(|json| serde_json::from_str(json).context(error::DeserializeSnafu { json }))
            .transpose()
    }

    /// Enables HLL with validated options.
    #[cfg(feature = "enterprise")]
    pub fn with_hll_options(mut self, options: HllOptions) -> Result<Self> {
        self.set_hll_options(&options)?;
        Ok(self)
    }

    /// Sets HLL options without modifying other algorithm metadata.
    #[cfg(feature = "enterprise")]
    pub fn set_hll_options(&mut self, options: &HllOptions) -> Result<()> {
        options.validate()?;
        let json = serde_json::to_string(options).context(error::SerializeSnafu)?;
        self.metadata.insert(HLL_KEY.to_string(), json);
        Ok(())
    }

    /// Removes only HLL options.
    #[cfg(feature = "enterprise")]
    pub fn unset_hll_options(&mut self) {
        self.metadata.remove(HLL_KEY);
    }

    /// Retrieves independently enabled KLL options, validating stored parameters.
    #[cfg(feature = "enterprise")]
    pub fn kll_options(&self) -> Result<Option<KllOptions>> {
        self.metadata
            .get(KLL_KEY)
            .map(|json| serde_json::from_str(json).context(error::DeserializeSnafu { json }))
            .transpose()
    }

    /// Enables KLL with validated options.
    #[cfg(feature = "enterprise")]
    pub fn with_kll_options(mut self, options: KllOptions) -> Result<Self> {
        self.set_kll_options(&options)?;
        Ok(self)
    }

    /// Sets KLL options without modifying other algorithm metadata.
    #[cfg(feature = "enterprise")]
    pub fn set_kll_options(&mut self, options: &KllOptions) -> Result<()> {
        options.validate()?;
        let json = serde_json::to_string(options).context(error::SerializeSnafu)?;
        self.metadata.insert(KLL_KEY.to_string(), json);
        Ok(())
    }

    /// Removes only KLL options.
    #[cfg(feature = "enterprise")]
    pub fn unset_kll_options(&mut self) {
        self.metadata.remove(KLL_KEY);
    }

    /// Retrieves independently enabled MG options, validating stored parameters.
    #[cfg(feature = "enterprise")]
    pub fn mg_options(&self) -> Result<Option<MgOptions>> {
        self.metadata
            .get(MG_KEY)
            .map(|json| serde_json::from_str(json).context(error::DeserializeSnafu { json }))
            .transpose()
    }

    /// Enables MG with validated options.
    #[cfg(feature = "enterprise")]
    pub fn with_mg_options(mut self, options: MgOptions) -> Result<Self> {
        self.set_mg_options(&options)?;
        Ok(self)
    }

    /// Sets MG options without modifying other algorithm metadata.
    #[cfg(feature = "enterprise")]
    pub fn set_mg_options(&mut self, options: &MgOptions) -> Result<()> {
        options.validate()?;
        let json = serde_json::to_string(options).context(error::SerializeSnafu)?;
        self.metadata.insert(MG_KEY.to_string(), json);
        Ok(())
    }

    /// Removes only MG options.
    #[cfg(feature = "enterprise")]
    pub fn unset_mg_options(&mut self) {
        self.metadata.remove(MG_KEY);
    }

    /// Retrieves the SST compression options for the column.
    pub fn compression_options(&self) -> Result<Option<CompressionOptions>> {
        match self.metadata.get(COMPRESSION_KEY) {
            None => Ok(None),
            Some(json) => {
                let options = serde_json::from_str(json).map_err(|e| {
                    error::InvalidCompressionOptionSnafu {
                        msg: format!("invalid compression metadata for column {}: {e}", self.name),
                    }
                    .build()
                })?;
                self.validate_compression_options(&options)?;
                Ok(Some(options))
            }
        }
    }

    /// Sets the SST compression options. Nested types are rejected: their values are
    /// stored in child columns that the options would not reach.
    pub fn with_compression_options(mut self, options: CompressionOptions) -> Result<Self> {
        self.validate_compression_options(&options)?;
        self.metadata.insert(
            COMPRESSION_KEY.to_string(),
            serde_json::to_string(&options).context(error::SerializeSnafu)?,
        );
        Ok(self)
    }

    fn validate_compression_options(&self, options: &CompressionOptions) -> Result<()> {
        options.validate()?;
        ensure!(
            !self.data_type.as_arrow_type().is_nested(),
            error::InvalidCompressionOptionSnafu {
                msg: format!(
                    "compression options are not supported on column {} of type {}",
                    self.name, self.data_type
                ),
            }
        );
        if options.encoding == Some(ColumnEncoding::DeltaBinaryPacked) {
            ensure!(
                self.data_type.is_timestamp() || self.data_type.as_arrow_type().is_integer(),
                error::InvalidCompressionOptionSnafu {
                    msg: format!(
                        "encoding delta_binary_packed requires an integer or timestamp column, but column {} is {}",
                        self.name, self.data_type
                    ),
                }
            );
        }
        Ok(())
    }

    pub fn extension_type<E>(&self) -> Result<Option<E>>
    where
        E: ExtensionType,
    {
        let extension_type_name = self.metadata.get(EXTENSION_TYPE_NAME_KEY);

        if extension_type_name.map(|s| s.as_str()) == Some(E::NAME) {
            let extension_metadata = self.metadata.get(EXTENSION_TYPE_METADATA_KEY);
            let extension_metadata =
                E::deserialize_metadata(extension_metadata.map(|s| s.as_str()))
                    .context(ArrowMetadataSnafu)?;

            let extension = E::try_new(&self.data_type.as_arrow_type(), extension_metadata)
                .context(ArrowMetadataSnafu)?;
            Ok(Some(extension))
        } else {
            Ok(None)
        }
    }

    /// Sets the Arrow extension type metadata for this column.
    pub fn with_extension_type<E>(&mut self, extension_type: &E)
    where
        E: ExtensionType,
    {
        self.metadata
            .insert(EXTENSION_TYPE_NAME_KEY.to_string(), E::NAME.to_string());

        if let Some(extension_metadata) = extension_type.serialize_metadata() {
            self.metadata
                .insert(EXTENSION_TYPE_METADATA_KEY.to_string(), extension_metadata);
        } else {
            // Replacing an extension must not retain metadata owned by the previous type.
            self.metadata.remove(EXTENSION_TYPE_METADATA_KEY);
        }
    }

    pub fn is_indexed(&self) -> bool {
        self.is_inverted_indexed() || self.is_fulltext_indexed() || self.is_skipping_indexed()
    }
}

fn metadata_size(metadata: &Metadata) -> usize {
    mem::size_of::<(String, String)>() * metadata.capacity()
        + metadata
            .iter()
            .map(|(key, value)| key.capacity() + value.capacity())
            .sum::<usize>()
}

fn column_default_constraint_size(default_constraint: &ColumnDefaultConstraint) -> usize {
    match default_constraint {
        ColumnDefaultConstraint::Function(expr) => expr.capacity(),
        ColumnDefaultConstraint::Value(value) => value.as_value_ref().data_size(),
    }
}

/// Column extended type set in column schema's metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnExtType {
    /// Json type.
    Json,

    /// Vector type with dimension.
    Vector(u32),
}

impl fmt::Display for ColumnExtType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ColumnExtType::Json => write!(f, "Json"),
            ColumnExtType::Vector(dim) => write!(f, "Vector({})", dim),
        }
    }
}

impl FromStr for ColumnExtType {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "Json" => Ok(ColumnExtType::Json),
            _ if s.starts_with("Vector(") && s.ends_with(')') => s[7..s.len() - 1]
                .parse::<u32>()
                .map(ColumnExtType::Vector)
                .map_err(|_| "Invalid dimension for Vector".to_string()),
            _ => Err("Unknown variant".to_string()),
        }
    }
}

impl TryFrom<&Field> for ColumnSchema {
    type Error = Error;

    fn try_from(field: &Field) -> Result<ColumnSchema> {
        let mut data_type = ConcreteDataType::try_from(field.data_type())?;
        // Override the data type if it is specified in the metadata.
        if let Some(s) = field.metadata().get(TYPE_KEY) {
            let extype = ColumnExtType::from_str(s)
                .map_err(|_| ParseExtendedTypeSnafu { value: s }.build())?;
            match extype {
                ColumnExtType::Json => {
                    data_type = ConcreteDataType::json_datatype();
                }
                ColumnExtType::Vector(dim) => {
                    data_type = ConcreteDataType::vector_datatype(dim);
                }
            }
        }
        let mut metadata = field.metadata().clone();
        let default_constraint = match metadata.remove(DEFAULT_CONSTRAINT_KEY) {
            Some(json) => {
                Some(serde_json::from_str(&json).context(error::DeserializeSnafu { json })?)
            }
            None => None,
        };
        let mut is_time_index = metadata.contains_key(TIME_INDEX_KEY);
        if is_time_index && !data_type.is_timestamp() {
            // If the column is time index but the data type is not timestamp, it is invalid.
            // We set the time index to false and remove the metadata.
            // This is possible if we cast the time index column to another type. DataFusion will
            // keep the metadata:
            // https://github.com/apache/datafusion/pull/12951
            is_time_index = false;
            metadata.remove(TIME_INDEX_KEY);
            common_telemetry::debug!(
                "Column {} is not timestamp ({:?}) but has time index metadata",
                data_type,
                field.name(),
            );
        }

        Ok(ColumnSchema {
            name: field.name().clone(),
            data_type,
            is_nullable: field.is_nullable(),
            is_time_index,
            default_constraint,
            metadata,
        })
    }
}

impl TryFrom<&ColumnSchema> for Field {
    type Error = Error;

    fn try_from(column_schema: &ColumnSchema) -> Result<Field> {
        let mut metadata = column_schema.metadata.clone();
        if let Some(value) = &column_schema.default_constraint {
            // Adds an additional metadata to store the default constraint.
            let old = metadata.insert(
                DEFAULT_CONSTRAINT_KEY.to_string(),
                serde_json::to_string(&value).context(error::SerializeSnafu)?,
            );

            ensure!(
                old.is_none(),
                error::DuplicateMetaSnafu {
                    key: DEFAULT_CONSTRAINT_KEY,
                }
            );
        }

        Ok(Field::new(
            &column_schema.name,
            column_schema.data_type.as_arrow_type(),
            column_schema.is_nullable(),
        )
        .with_metadata(metadata))
    }
}

/// The arrow field metadata that declares a column as carrying the metric name of its rows.
///
/// A producer that builds an arrow [Field] directly, rather than through a [ColumnSchema], attaches
/// this to the name column so the response layer reads the name from it; see [METRIC_NAME_KEY].
pub fn metric_name_field_metadata() -> Metadata {
    let mut metadata = Metadata::new();
    let _ = metadata.insert(METRIC_NAME_KEY.to_string(), "true".to_string());
    metadata
}

/// Whether the metadata of `field` declares it as carrying the metric name of its rows.
pub fn is_metric_name_field(field: &Field) -> bool {
    field
        .metadata()
        .get(METRIC_NAME_KEY)
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// Fulltext options for a column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Visit, VisitMut)]
#[serde(rename_all = "kebab-case")]
pub struct FulltextOptions {
    /// Whether the fulltext index is enabled.
    pub enable: bool,
    /// The fulltext analyzer to use.
    #[serde(default)]
    pub analyzer: FulltextAnalyzer,
    /// Whether the fulltext index is case-sensitive.
    #[serde(default)]
    pub case_sensitive: bool,
    /// The fulltext backend to use.
    #[serde(default)]
    pub backend: FulltextBackend,
    /// The granularity of the fulltext index (for bloom backend only)
    #[serde(default = "fulltext_options_default_granularity")]
    pub granularity: u32,
    /// The false positive rate of the fulltext index (for bloom backend only)
    #[serde(default = "index_options_default_false_positive_rate_in_10000")]
    pub false_positive_rate_in_10000: u32,
    /// Whether the index records where terms occur in rows, which answers
    /// phrases exactly (native backend only). Omitted when false so that columns
    /// without it keep their serialized form.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub positions: bool,
}

fn fulltext_options_default_granularity() -> u32 {
    DEFAULT_GRANULARITY
}

fn index_options_default_false_positive_rate_in_10000() -> u32 {
    (DEFAULT_FALSE_POSITIVE_RATE * 10000.0) as u32
}

impl FulltextOptions {
    /// Creates a new fulltext options.
    pub fn new(
        enable: bool,
        analyzer: FulltextAnalyzer,
        case_sensitive: bool,
        backend: FulltextBackend,
        granularity: u32,
        false_positive_rate: f64,
    ) -> Result<Self> {
        ensure!(
            0.0 < false_positive_rate && false_positive_rate <= 1.0,
            error::InvalidFulltextOptionSnafu {
                msg: format!(
                    "Invalid false positive rate: {false_positive_rate}, expected: 0.0 < rate <= 1.0"
                ),
            }
        );
        ensure!(
            granularity > 0,
            error::InvalidFulltextOptionSnafu {
                msg: format!("Invalid granularity: {granularity}, expected: positive integer"),
            }
        );
        Ok(Self::new_unchecked(
            enable,
            analyzer,
            case_sensitive,
            backend,
            granularity,
            false_positive_rate,
        ))
    }

    /// Creates a new fulltext options without checking `false_positive_rate` and `granularity`.
    pub fn new_unchecked(
        enable: bool,
        analyzer: FulltextAnalyzer,
        case_sensitive: bool,
        backend: FulltextBackend,
        granularity: u32,
        false_positive_rate: f64,
    ) -> Self {
        Self {
            enable,
            analyzer,
            case_sensitive,
            backend,
            granularity,
            false_positive_rate_in_10000: (false_positive_rate * 10000.0) as u32,
            positions: false,
        }
    }

    /// Sets whether the index records term positions.
    pub fn with_positions(mut self, positions: bool) -> Result<Self> {
        self.positions = positions;
        self.check_positions()?;
        Ok(self)
    }

    /// Rejects positions on the Bloom backend, which can't record them, and
    /// on case-sensitive columns, whose phrases no query reads by position.
    pub fn check_positions(&self) -> Result<()> {
        ensure!(
            !self.positions || self.backend != FulltextBackend::Bloom,
            error::InvalidFulltextOptionSnafu {
                msg: "positions require backend 'inverted'".to_string(),
            }
        );
        ensure!(
            !self.positions || !self.case_sensitive,
            error::InvalidFulltextOptionSnafu {
                msg: "positions require 'case_sensitive' = 'false'".to_string(),
            }
        );
        Ok(())
    }

    /// Gets the false positive rate.
    pub fn false_positive_rate(&self) -> f64 {
        self.false_positive_rate_in_10000 as f64 / 10000.0
    }
}

impl Default for FulltextOptions {
    fn default() -> Self {
        Self::new_unchecked(
            false,
            FulltextAnalyzer::default(),
            false,
            FulltextBackend::default(),
            DEFAULT_GRANULARITY,
            DEFAULT_FALSE_POSITIVE_RATE,
        )
    }
}

impl fmt::Display for FulltextOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "enable={}", self.enable)?;
        if self.enable {
            write!(f, ", analyzer={}", self.analyzer)?;
            write!(f, ", case_sensitive={}", self.case_sensitive)?;
            write!(f, ", backend={}", self.backend)?;
            if self.backend == FulltextBackend::Bloom {
                write!(f, ", granularity={}", self.granularity)?;
                write!(f, ", false_positive_rate={}", self.false_positive_rate())?;
            }
            if self.positions {
                write!(f, ", positions=true")?;
            }
        }
        Ok(())
    }
}

/// The backend of the fulltext index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, Visit, VisitMut)]
#[serde(rename_all = "kebab-case")]
pub enum FulltextBackend {
    #[default]
    Bloom,
    /// The native inverted index. Tantivy is no longer used.
    // TODO: rename to `Native` with `#[serde(rename = "tantivy")]`, so stored
    // schemas keep the same name.
    Tantivy,
}

impl fmt::Display for FulltextBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FulltextBackend::Tantivy => write!(f, "tantivy"),
            FulltextBackend::Bloom => write!(f, "bloom"),
        }
    }
}

impl TryFrom<HashMap<String, String>> for FulltextOptions {
    type Error = Error;

    fn try_from(options: HashMap<String, String>) -> Result<Self> {
        let mut fulltext_options = FulltextOptions {
            enable: true,
            ..Default::default()
        };

        if let Some(enable) = options.get(COLUMN_FULLTEXT_CHANGE_OPT_KEY_ENABLE) {
            match enable.to_ascii_lowercase().as_str() {
                "true" => fulltext_options.enable = true,
                "false" => fulltext_options.enable = false,
                _ => {
                    return InvalidFulltextOptionSnafu {
                        msg: format!("{enable}, expected: 'true' | 'false'"),
                    }
                    .fail();
                }
            }
        };

        if let Some(analyzer) = options.get(COLUMN_FULLTEXT_OPT_KEY_ANALYZER) {
            match analyzer.to_ascii_lowercase().as_str() {
                "english" => fulltext_options.analyzer = FulltextAnalyzer::English,
                "chinese" => fulltext_options.analyzer = FulltextAnalyzer::Chinese,
                _ => {
                    return InvalidFulltextOptionSnafu {
                        msg: format!("{analyzer}, expected: 'English' | 'Chinese'"),
                    }
                    .fail();
                }
            }
        };

        if let Some(case_sensitive) = options.get(COLUMN_FULLTEXT_OPT_KEY_CASE_SENSITIVE) {
            match case_sensitive.to_ascii_lowercase().as_str() {
                "true" => fulltext_options.case_sensitive = true,
                "false" => fulltext_options.case_sensitive = false,
                _ => {
                    return InvalidFulltextOptionSnafu {
                        msg: format!("{case_sensitive}, expected: 'true' | 'false'"),
                    }
                    .fail();
                }
            }
        }

        if let Some(backend) = options.get(COLUMN_FULLTEXT_OPT_KEY_BACKEND) {
            match backend.to_ascii_lowercase().as_str() {
                "bloom" => fulltext_options.backend = FulltextBackend::Bloom,
                // Both names select the native index. The variant keeps its
                // `tantivy` name so that older versions can read the schema.
                "inverted" | "tantivy" => fulltext_options.backend = FulltextBackend::Tantivy,
                _ => {
                    return InvalidFulltextOptionSnafu {
                        msg: format!("{backend}, expected: 'bloom' | 'inverted' | 'tantivy'"),
                    }
                    .fail();
                }
            }
        }

        if let Some(positions) = options.get(COLUMN_FULLTEXT_OPT_KEY_POSITIONS) {
            match positions.to_ascii_lowercase().as_str() {
                "true" => fulltext_options.positions = true,
                "false" => fulltext_options.positions = false,
                _ => {
                    return InvalidFulltextOptionSnafu {
                        msg: format!("{positions}, expected: 'true' | 'false'"),
                    }
                    .fail();
                }
            }
        }
        fulltext_options.check_positions()?;

        if fulltext_options.backend == FulltextBackend::Bloom {
            // Parse granularity with default value 10240
            let granularity = match options.get(COLUMN_FULLTEXT_OPT_KEY_GRANULARITY) {
                Some(value) => value
                    .parse::<u32>()
                    .ok()
                    .filter(|&v| v > 0)
                    .ok_or_else(|| {
                        error::InvalidFulltextOptionSnafu {
                            msg: format!(
                                "Invalid granularity: {value}, expected: positive integer"
                            ),
                        }
                        .build()
                    })?,
                None => DEFAULT_GRANULARITY,
            };
            fulltext_options.granularity = granularity;

            // Parse false positive rate with default value 0.01
            let false_positive_rate = match options.get(COLUMN_FULLTEXT_OPT_KEY_FALSE_POSITIVE_RATE)
            {
                Some(value) => value
                    .parse::<f64>()
                    .ok()
                    .filter(|&v| v > 0.0 && v <= 1.0)
                    .ok_or_else(|| {
                        error::InvalidFulltextOptionSnafu {
                            msg: format!(
                                "Invalid false positive rate: {value}, expected: 0.0 < rate <= 1.0"
                            ),
                        }
                        .build()
                    })?,
                None => DEFAULT_FALSE_POSITIVE_RATE,
            };
            fulltext_options.false_positive_rate_in_10000 = (false_positive_rate * 10000.0) as u32;
        }

        Ok(fulltext_options)
    }
}

/// Fulltext analyzer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, Visit, VisitMut)]
pub enum FulltextAnalyzer {
    #[default]
    English,
    Chinese,
}

impl fmt::Display for FulltextAnalyzer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FulltextAnalyzer::English => write!(f, "English"),
            FulltextAnalyzer::Chinese => write!(f, "Chinese"),
        }
    }
}

/// Skipping options for a column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Visit, VisitMut)]
#[serde(rename_all = "kebab-case")]
pub struct SkippingIndexOptions {
    /// The granularity of the skip index.
    pub granularity: u32,
    /// The false positive rate of the skip index (in ten-thousandths, e.g., 100 = 1%).
    #[serde(default = "index_options_default_false_positive_rate_in_10000")]
    pub false_positive_rate_in_10000: u32,
    /// The type of the skip index.
    #[serde(default)]
    pub index_type: SkippingIndexType,
}

impl SkippingIndexOptions {
    /// Creates a new skipping index options without checking `false_positive_rate` and `granularity`.
    pub fn new_unchecked(
        granularity: u32,
        false_positive_rate: f64,
        index_type: SkippingIndexType,
    ) -> Self {
        Self {
            granularity,
            false_positive_rate_in_10000: (false_positive_rate * 10000.0) as u32,
            index_type,
        }
    }

    /// Creates a new skipping index options.
    pub fn new(
        granularity: u32,
        false_positive_rate: f64,
        index_type: SkippingIndexType,
    ) -> Result<Self> {
        ensure!(
            0.0 < false_positive_rate && false_positive_rate <= 1.0,
            error::InvalidSkippingIndexOptionSnafu {
                msg: format!(
                    "Invalid false positive rate: {false_positive_rate}, expected: 0.0 < rate <= 1.0"
                ),
            }
        );
        ensure!(
            granularity > 0,
            error::InvalidSkippingIndexOptionSnafu {
                msg: format!("Invalid granularity: {granularity}, expected: positive integer"),
            }
        );
        Ok(Self::new_unchecked(
            granularity,
            false_positive_rate,
            index_type,
        ))
    }

    /// Gets the false positive rate.
    pub fn false_positive_rate(&self) -> f64 {
        self.false_positive_rate_in_10000 as f64 / 10000.0
    }
}

impl Default for SkippingIndexOptions {
    fn default() -> Self {
        Self::new_unchecked(
            DEFAULT_GRANULARITY,
            DEFAULT_FALSE_POSITIVE_RATE,
            SkippingIndexType::default(),
        )
    }
}

impl fmt::Display for SkippingIndexOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "granularity={}", self.granularity)?;
        write!(f, ", false_positive_rate={}", self.false_positive_rate())?;
        write!(f, ", index_type={}", self.index_type)?;
        Ok(())
    }
}

/// Skip index types.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Visit, VisitMut)]
pub enum SkippingIndexType {
    #[default]
    BloomFilter,
}

impl fmt::Display for SkippingIndexType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SkippingIndexType::BloomFilter => write!(f, "BLOOM"),
        }
    }
}

/// Compression algorithms for SST columns.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompressionType {
    #[default]
    Zstd,
}

impl fmt::Display for CompressionType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompressionType::Zstd => write!(f, "zstd"),
        }
    }
}

/// Parquet value encodings for SST columns. Both replace the default dictionary encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnEncoding {
    Plain,
    /// Only valid for integer and timestamp columns.
    DeltaBinaryPacked,
}

impl fmt::Display for ColumnEncoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ColumnEncoding::Plain => write!(f, "plain"),
            ColumnEncoding::DeltaBinaryPacked => write!(f, "delta_binary_packed"),
        }
    }
}

/// Parquet compression settings for a column in SSTs. Unset fields keep the SST defaults.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompressionOptions {
    #[serde(rename = "type", default)]
    pub compression_type: CompressionType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<ReadableSize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encoding: Option<ColumnEncoding>,
}

impl CompressionOptions {
    fn validate(&self) -> Result<()> {
        if let Some(level) = self.level {
            ensure!(
                ZSTD_LEVELS.contains(&level),
                error::InvalidCompressionOptionSnafu {
                    msg: format!("invalid level: {level}, expected: an integer in 1..=22"),
                }
            );
        }
        if let Some(page_size) = self.page_size {
            ensure!(
                page_size.as_bytes() > 0,
                error::InvalidCompressionOptionSnafu {
                    msg: "page_size must be positive",
                }
            );
        }
        Ok(())
    }

    /// Returns the options as `COMPRESSION WITH (...)` key-value pairs.
    pub fn to_options_map(&self) -> HashMap<String, String> {
        let mut map = HashMap::from([(
            COLUMN_COMPRESSION_OPT_KEY_TYPE.to_string(),
            self.compression_type.to_string(),
        )]);
        if let Some(level) = self.level {
            map.insert(
                COLUMN_COMPRESSION_OPT_KEY_LEVEL.to_string(),
                level.to_string(),
            );
        }
        if let Some(page_size) = self.page_size {
            // `Display` rounds to one decimal; the serde form is exact and parses back.
            let page_size = match serde_json::to_value(page_size) {
                Ok(serde_json::Value::String(size)) => size,
                _ => page_size.as_bytes().to_string(),
            };
            map.insert(COLUMN_COMPRESSION_OPT_KEY_PAGE_SIZE.to_string(), page_size);
        }
        if let Some(encoding) = self.encoding {
            map.insert(
                COLUMN_COMPRESSION_OPT_KEY_ENCODING.to_string(),
                encoding.to_string(),
            );
        }
        map
    }
}

/// Valid zstd levels, as accepted by the parquet writer.
const ZSTD_LEVELS: std::ops::RangeInclusive<i32> = 1..=22;

impl TryFrom<HashMap<String, String>> for CompressionOptions {
    type Error = Error;

    fn try_from(options: HashMap<String, String>) -> Result<Self> {
        let compression_type = match options.get(COLUMN_COMPRESSION_OPT_KEY_TYPE) {
            Some(value) if value.eq_ignore_ascii_case("zstd") => CompressionType::Zstd,
            Some(value) => {
                return error::InvalidCompressionOptionSnafu {
                    msg: format!("invalid type: {value}, expected: 'zstd'"),
                }
                .fail();
            }
            None => CompressionType::default(),
        };

        let level = options
            .get(COLUMN_COMPRESSION_OPT_KEY_LEVEL)
            .map(|value| {
                value
                    .parse::<i32>()
                    .ok()
                    .filter(|level| ZSTD_LEVELS.contains(level))
                    .ok_or_else(|| {
                        error::InvalidCompressionOptionSnafu {
                            msg: format!(
                                "invalid level: {value}, expected: an integer in {}..={}",
                                ZSTD_LEVELS.start(),
                                ZSTD_LEVELS.end()
                            ),
                        }
                        .build()
                    })
            })
            .transpose()?;

        let page_size = options
            .get(COLUMN_COMPRESSION_OPT_KEY_PAGE_SIZE)
            .map(|value| {
                ReadableSize::from_str(value)
                    .ok()
                    .filter(|size| size.as_bytes() > 0)
                    .ok_or_else(|| {
                        error::InvalidCompressionOptionSnafu {
                            msg: format!(
                                "invalid page_size: {value}, expected: a positive size such as '8MiB'"
                            ),
                        }
                        .build()
                    })
            })
            .transpose()?;

        let encoding = options
            .get(COLUMN_COMPRESSION_OPT_KEY_ENCODING)
            .map(|value| match value.to_ascii_lowercase().as_str() {
                "plain" => Ok(ColumnEncoding::Plain),
                "delta_binary_packed" => Ok(ColumnEncoding::DeltaBinaryPacked),
                _ => error::InvalidCompressionOptionSnafu {
                    msg: format!(
                        "invalid encoding: {value}, expected: 'plain' or 'delta_binary_packed'"
                    ),
                }
                .fail(),
            })
            .transpose()?;

        Ok(CompressionOptions {
            compression_type,
            level,
            page_size,
            encoding,
        })
    }
}

impl TryFrom<HashMap<String, String>> for SkippingIndexOptions {
    type Error = Error;

    fn try_from(options: HashMap<String, String>) -> Result<Self> {
        // Parse granularity with default value 1
        let granularity = match options.get(COLUMN_SKIPPING_INDEX_OPT_KEY_GRANULARITY) {
            Some(value) => value
                .parse::<u32>()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| {
                    error::InvalidSkippingIndexOptionSnafu {
                        msg: format!("Invalid granularity: {value}, expected: positive integer"),
                    }
                    .build()
                })?,
            None => DEFAULT_GRANULARITY,
        };

        // Parse false positive rate with default value 100
        let false_positive_rate =
            match options.get(COLUMN_SKIPPING_INDEX_OPT_KEY_FALSE_POSITIVE_RATE) {
                Some(value) => value
                    .parse::<f64>()
                    .ok()
                    .filter(|&v| v > 0.0 && v <= 1.0)
                    .ok_or_else(|| {
                        error::InvalidSkippingIndexOptionSnafu {
                            msg: format!(
                                "Invalid false positive rate: {value}, expected: 0.0 < rate <= 1.0"
                            ),
                        }
                        .build()
                    })?,
                None => DEFAULT_FALSE_POSITIVE_RATE,
            };

        // Parse index type with default value BloomFilter
        let index_type = match options.get(COLUMN_SKIPPING_INDEX_OPT_KEY_TYPE) {
            Some(typ) => match typ.to_ascii_uppercase().as_str() {
                "BLOOM" => SkippingIndexType::BloomFilter,
                _ => {
                    return error::InvalidSkippingIndexOptionSnafu {
                        msg: format!("Invalid index type: {typ}, expected: 'BLOOM'"),
                    }
                    .fail();
                }
            },
            None => SkippingIndexType::default(),
        };

        Ok(SkippingIndexOptions::new_unchecked(
            granularity,
            false_positive_rate,
            index_type,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType as ArrowDataType, TimeUnit};
    use serde_json::json;

    use super::*;
    use crate::extension::json::{Json2ExtensionType, JsonExtensionType, JsonMetadata};
    use crate::json::{JsonSettings, JsonTypeHint};
    use crate::types::json_type::JsonNativeType;
    use crate::types::{StructField, StructType};
    use crate::value::Value;
    use crate::vectors::Int32Vector;

    #[test]
    fn test_column_schema() {
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true);
        let field = Field::try_from(&column_schema).unwrap();
        assert_eq!("test", field.name());
        assert_eq!(ArrowDataType::Int32, *field.data_type());
        assert!(field.is_nullable());

        let new_column_schema = ColumnSchema::try_from(&field).unwrap();
        assert_eq!(column_schema, new_column_schema);
    }

    #[test]
    fn test_with_extension_type_replaces_metadata() {
        let mut schema = ColumnSchema::new("j", ConcreteDataType::json_datatype(), true);

        schema.with_extension_type(&Json2ExtensionType::default());
        assert_eq!(
            Some(Json2ExtensionType::NAME),
            schema
                .metadata()
                .get(EXTENSION_TYPE_NAME_KEY)
                .map(String::as_str)
        );
        assert!(schema.metadata().contains_key(EXTENSION_TYPE_METADATA_KEY));

        schema.with_extension_type(&JsonExtensionType);
        assert_eq!(
            Some(JsonExtensionType::NAME),
            schema
                .metadata()
                .get(EXTENSION_TYPE_NAME_KEY)
                .map(String::as_str)
        );
        assert!(!schema.metadata().contains_key(EXTENSION_TYPE_METADATA_KEY));
    }

    #[test]
    fn test_path_index_options_roundtrip_and_independence() {
        let path_options =
            SkippingIndexOptions::new(64, 0.01, SkippingIndexType::BloomFilter).unwrap();
        let skipping =
            SkippingIndexOptions::new(128, 0.02, SkippingIndexType::BloomFilter).unwrap();
        let hint_skipping =
            SkippingIndexOptions::new(256, 0.01, SkippingIndexType::BloomFilter).unwrap();
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["user".to_string(), "name".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: true,
                skipping_index: Some(hint_skipping),
                fulltext_index: None,
            }],
            Some(7),
        )
        .unwrap();
        let mut column = ColumnSchema::new(
            "payload",
            ConcreteDataType::json2(JsonNativeType::object()),
            true,
        );
        column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings.clone(),
        ))));
        assert_eq!(None, column.path_index_options().unwrap());
        assert!(!column.metadata().contains_key(PATH_INDEX_KEY));
        let mut column = column
            .with_skipping_options(skipping.clone())
            .unwrap()
            .with_path_index_options(path_options.clone())
            .unwrap();
        let extension_metadata = column.metadata()[EXTENSION_TYPE_METADATA_KEY].clone();
        let skipping_metadata = column.metadata()[SKIPPING_INDEX_KEY].clone();
        assert_eq!(r#"{"granularity":64}"#, column.metadata()[PATH_INDEX_KEY]);
        assert_eq!(
            Some(path_options.clone()),
            column.path_index_options().unwrap()
        );
        assert_eq!(Some(skipping), column.skipping_index_options().unwrap());
        assert_eq!(
            &settings,
            column
                .extension_type::<Json2ExtensionType>()
                .unwrap()
                .unwrap()
                .metadata()
                .json_settings()
        );
        let encoded = serde_json::to_string(&column).unwrap();
        let decoded: ColumnSchema = serde_json::from_str(&encoded).unwrap();
        assert_eq!(column, decoded);
        assert_eq!(Some(path_options), decoded.path_index_options().unwrap());
        let field = Field::try_from(&column).unwrap();
        assert_eq!(
            column.metadata()[PATH_INDEX_KEY],
            field.metadata()[PATH_INDEX_KEY]
        );

        let replacement =
            SkippingIndexOptions::new(512, 0.01, SkippingIndexType::BloomFilter).unwrap();
        column.set_path_index_options(&replacement).unwrap();
        assert_eq!(Some(replacement), column.path_index_options().unwrap());
        assert_eq!(
            extension_metadata,
            column.metadata()[EXTENSION_TYPE_METADATA_KEY]
        );
        assert_eq!(skipping_metadata, column.metadata()[SKIPPING_INDEX_KEY]);
    }

    #[test]
    fn test_path_index_rejects_invalid_type_and_options() {
        let valid = SkippingIndexOptions::default();
        for data_type in [
            ConcreteDataType::string_datatype(),
            ConcreteDataType::json_datatype(),
        ] {
            let mut column = ColumnSchema::new("payload", data_type, true);
            column.with_extension_type(&Json2ExtensionType::default());
            assert!(column.set_path_index_options(&valid).is_err());
            assert!(!column.metadata().contains_key(PATH_INDEX_KEY));
            assert!(
                column
                    .clone()
                    .with_path_index_options(valid.clone())
                    .is_err()
            );
            column.mut_metadata().insert(
                PATH_INDEX_KEY.to_string(),
                r#"{"granularity":10240}"#.to_string(),
            );
            assert!(column.path_index_options().is_err());
        }

        let mut column = ColumnSchema::new(
            "payload",
            ConcreteDataType::json2(JsonNativeType::object()),
            true,
        );
        column.with_extension_type(&Json2ExtensionType::default());
        column.set_path_index_options(&valid).unwrap();
        let valid_metadata = column.metadata()[PATH_INDEX_KEY].clone();
        for invalid in [
            SkippingIndexOptions {
                granularity: 0,
                ..valid.clone()
            },
            SkippingIndexOptions {
                false_positive_rate_in_10000: 0,
                ..valid.clone()
            },
            SkippingIndexOptions {
                false_positive_rate_in_10000: 10001,
                ..valid.clone()
            },
            SkippingIndexOptions {
                false_positive_rate_in_10000: 200,
                ..valid.clone()
            },
        ] {
            assert!(column.set_path_index_options(&invalid).is_err());
            assert!(column.clone().with_path_index_options(invalid).is_err());
            assert_eq!(valid_metadata, column.metadata()[PATH_INDEX_KEY]);
        }
        for invalid in [
            "not json",
            "{}",
            "[1]",
            "null",
            r#"{"granularity":0}"#,
            r#"{"granularity":-1}"#,
            r#"{"granularity":4294967296}"#,
            r#"{"granularity":1,"granularity":2}"#,
            r#"{"granularity":1,"false-positive-rate-in-10000":100}"#,
            r#"{"granularity":1,"false-positive-rate-in-10000":10001}"#,
            r#"{"granularity":1,"false_positive_rate":0.01}"#,
            r#"{"granularity":1,"index-type":"BloomFilter"}"#,
            r#"{"granularity":1,"backend":"BloomFilter"}"#,
            r#"{"granularity":1,"unknown":true}"#,
        ] {
            column
                .mut_metadata()
                .insert(PATH_INDEX_KEY.to_string(), invalid.to_string());
            assert!(column.path_index_options().is_err(), "{invalid}");
        }
    }

    #[test]
    fn test_column_schema_with_default_constraint() {
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true)
            .with_default_constraint(Some(ColumnDefaultConstraint::Value(Value::from(99))))
            .unwrap();
        assert!(
            column_schema
                .metadata()
                .get(DEFAULT_CONSTRAINT_KEY)
                .is_none()
        );

        let field = Field::try_from(&column_schema).unwrap();
        assert_eq!("test", field.name());
        assert_eq!(ArrowDataType::Int32, *field.data_type());
        assert!(field.is_nullable());
        assert_eq!(
            "{\"Value\":{\"Int32\":99}}",
            field.metadata().get(DEFAULT_CONSTRAINT_KEY).unwrap()
        );

        let new_column_schema = ColumnSchema::try_from(&field).unwrap();
        assert_eq!(column_schema, new_column_schema);
    }

    #[test]
    fn test_column_schema_with_metadata() {
        let metadata = Metadata::from([
            ("k1".to_string(), "v1".to_string()),
            (COMMENT_KEY.to_string(), "test comment".to_string()),
        ]);
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true)
            .with_metadata(metadata)
            .with_default_constraint(Some(ColumnDefaultConstraint::null_value()))
            .unwrap();
        assert_eq!("v1", column_schema.metadata().get("k1").unwrap());
        assert_eq!("test comment", column_schema.column_comment().unwrap());
        assert!(
            column_schema
                .metadata()
                .get(DEFAULT_CONSTRAINT_KEY)
                .is_none()
        );

        let field = Field::try_from(&column_schema).unwrap();
        assert_eq!("v1", field.metadata().get("k1").unwrap());
        let _ = field.metadata().get(DEFAULT_CONSTRAINT_KEY).unwrap();

        let new_column_schema = ColumnSchema::try_from(&field).unwrap();
        assert_eq!(column_schema, new_column_schema);
    }

    #[test]
    fn test_column_schema_preserves_sketch_metadata() {
        let metadata = Metadata::from([
            (
                "greptime:hll".to_string(),
                r#"{"precision":10}"#.to_string(),
            ),
            ("greptime:kll".to_string(), r#"{"capacity":64}"#.to_string()),
            ("greptime:mg".to_string(), r#"{"capacity":64}"#.to_string()),
        ]);
        let column = ColumnSchema::new("v", ConcreteDataType::int64_datatype(), true)
            .with_metadata(metadata.clone());
        let field = Field::try_from(&column).unwrap();
        assert_eq!(&metadata, field.metadata());
        assert_eq!(column, ColumnSchema::try_from(&field).unwrap());
        assert_eq!(
            column,
            serde_json::from_str::<ColumnSchema>(&serde_json::to_string(&column).unwrap()).unwrap()
        );
    }

    #[test]
    fn test_column_schema_with_duplicate_metadata() {
        let metadata = Metadata::from([(DEFAULT_CONSTRAINT_KEY.to_string(), "v1".to_string())]);
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true)
            .with_metadata(metadata)
            .with_default_constraint(Some(ColumnDefaultConstraint::null_value()))
            .unwrap();
        assert!(Field::try_from(&column_schema).is_err());
    }

    #[test]
    fn test_column_schema_invalid_default_constraint() {
        assert!(
            ColumnSchema::new("test", ConcreteDataType::int32_datatype(), false)
                .with_default_constraint(Some(ColumnDefaultConstraint::null_value()))
                .is_err()
        );
    }

    #[test]
    fn test_column_default_constraint_try_into_from() {
        let default_constraint = ColumnDefaultConstraint::Value(Value::from(42i64));

        let bytes: Vec<u8> = default_constraint.clone().try_into().unwrap();
        let from_value = ColumnDefaultConstraint::try_from(&bytes[..]).unwrap();

        assert_eq!(default_constraint, from_value);
    }

    #[test]
    fn test_json2_v2_extension_requires_a_json2_column() {
        let extension =
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(JsonSettings::new_v2())));
        for (data_type, expected) in [
            (ConcreteDataType::json2(JsonNativeType::object()), true),
            (ConcreteDataType::json_datatype(), false),
            (ConcreteDataType::string_datatype(), false),
        ] {
            let mut column = ColumnSchema::new("c", data_type, true);
            column.with_extension_type(&extension);
            assert_eq!(
                expected,
                column.json2_v2_extension().is_some(),
                "{column:?}"
            );
        }
    }

    #[test]
    fn test_json2_write_defaults_match_row_builder() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["message".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let value = settings.encode(json!({"message": "a long default value", "extra": 42}))?;
        for metadata in [
            JsonMetadata::new_v1(settings.clone()),
            JsonMetadata::new(settings.clone()),
        ] {
            let mut column = ColumnSchema::new(
                "data",
                ConcreteDataType::json2(JsonNativeType::object()),
                true,
            );
            column.with_extension_type(&Json2ExtensionType::new(Arc::new(metadata)));
            for default in [None, Some(Value::Null), Some(value.clone())] {
                let column = column
                    .clone()
                    .with_default_constraint(default.clone().map(ColumnDefaultConstraint::Value))?;
                let mut expected = column.create_mutable_vector_for_write(3);
                let value = default.as_ref().unwrap_or(&Value::Null);
                for _ in 0..3 {
                    expected.try_push_value_ref(&value.as_value_ref())?;
                }
                let actual = column.create_default_vector_for_write(3)?;
                assert_eq!(
                    actual.map(|v| v.to_arrow_array()),
                    Some(expected.to_vector().to_arrow_array())
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_column_schema_create_default_null() {
        // Implicit default null.
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true);
        let v = column_schema.create_default_vector(5).unwrap().unwrap();
        assert_eq!(5, v.len());
        assert!(v.only_null());

        // Explicit default null.
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true)
            .with_default_constraint(Some(ColumnDefaultConstraint::null_value()))
            .unwrap();
        let v = column_schema.create_default_vector(5).unwrap().unwrap();
        assert_eq!(5, v.len());
        assert!(v.only_null());
    }

    #[test]
    fn test_column_schema_create_default_null_struct_with_list() {
        let list_type =
            ConcreteDataType::list_datatype(Arc::new(ConcreteDataType::int32_datatype()));
        let struct_type =
            ConcreteDataType::struct_datatype(StructType::new(Arc::new(vec![StructField::new(
                "values".to_string(),
                list_type,
                true,
            )])));
        let column_schema = ColumnSchema::new("test", struct_type, true);

        let v = column_schema.create_default_vector(5).unwrap().unwrap();

        assert_eq!(5, v.len());
        assert!(v.only_null());
    }

    #[test]
    fn test_column_schema_no_default() {
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), false);
        assert!(column_schema.create_default_vector(5).unwrap().is_none());
    }

    #[test]
    fn test_create_default_vector_for_padding() {
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true);
        let vector = column_schema.create_default_vector_for_padding(4);
        assert!(vector.only_null());
        assert_eq!(4, vector.len());

        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), false);
        let vector = column_schema.create_default_vector_for_padding(4);
        assert_eq!(4, vector.len());
        let expect: VectorRef = Arc::new(Int32Vector::from_slice([0, 0, 0, 0]));
        assert_eq!(expect, vector);
    }

    #[test]
    fn test_column_schema_single_create_default_null() {
        // Implicit default null.
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true);
        let v = column_schema.create_default().unwrap().unwrap();
        assert!(v.is_null());

        // Explicit default null.
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true)
            .with_default_constraint(Some(ColumnDefaultConstraint::null_value()))
            .unwrap();
        let v = column_schema.create_default().unwrap().unwrap();
        assert!(v.is_null());
    }

    #[test]
    fn test_column_schema_single_create_default_not_null() {
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), true)
            .with_default_constraint(Some(ColumnDefaultConstraint::Value(Value::Int32(6))))
            .unwrap();
        let v = column_schema.create_default().unwrap().unwrap();
        assert_eq!(v, Value::Int32(6));
    }

    #[test]
    fn test_column_schema_single_no_default() {
        let column_schema = ColumnSchema::new("test", ConcreteDataType::int32_datatype(), false);
        assert!(column_schema.create_default().unwrap().is_none());
    }

    #[test]
    fn test_debug_for_column_schema() {
        let column_schema_int8 =
            ColumnSchema::new("test_column_1", ConcreteDataType::int8_datatype(), true);

        let column_schema_int32 =
            ColumnSchema::new("test_column_2", ConcreteDataType::int32_datatype(), false);

        let formatted_int8 = format!("{:?}", column_schema_int8);
        let formatted_int32 = format!("{:?}", column_schema_int32);
        assert_eq!(formatted_int8, "test_column_1 Int8 null");
        assert_eq!(formatted_int32, "test_column_2 Int32 not null");
    }

    #[test]
    fn test_from_field_to_column_schema() {
        let field = Field::new("test", ArrowDataType::Int32, true);
        let column_schema = ColumnSchema::try_from(&field).unwrap();
        assert_eq!("test", column_schema.name);
        assert_eq!(ConcreteDataType::int32_datatype(), column_schema.data_type);
        assert!(column_schema.is_nullable);
        assert!(!column_schema.is_time_index);
        assert!(column_schema.default_constraint.is_none());
        assert!(column_schema.metadata.is_empty());

        let field = Field::new("test", ArrowDataType::Binary, true);
        let field = field.with_metadata(Metadata::from([(
            TYPE_KEY.to_string(),
            ConcreteDataType::json_datatype().name(),
        )]));
        let column_schema = ColumnSchema::try_from(&field).unwrap();
        assert_eq!("test", column_schema.name);
        assert_eq!(ConcreteDataType::json_datatype(), column_schema.data_type);
        assert!(column_schema.is_nullable);
        assert!(!column_schema.is_time_index);
        assert!(column_schema.default_constraint.is_none());
        assert_eq!(
            column_schema.metadata.get(TYPE_KEY).unwrap(),
            &ConcreteDataType::json_datatype().name()
        );

        let field = Field::new("test", ArrowDataType::Binary, true);
        let field = field.with_metadata(Metadata::from([(
            TYPE_KEY.to_string(),
            ConcreteDataType::vector_datatype(3).name(),
        )]));
        let column_schema = ColumnSchema::try_from(&field).unwrap();
        assert_eq!("test", column_schema.name);
        assert_eq!(
            ConcreteDataType::vector_datatype(3),
            column_schema.data_type
        );
        assert!(column_schema.is_nullable);
        assert!(!column_schema.is_time_index);
        assert!(column_schema.default_constraint.is_none());
        assert_eq!(
            column_schema.metadata.get(TYPE_KEY).unwrap(),
            &ConcreteDataType::vector_datatype(3).name()
        );
    }

    #[test]
    fn test_column_schema_fix_time_index() {
        let field = Field::new(
            "test",
            ArrowDataType::Timestamp(TimeUnit::Second, None),
            false,
        );
        let field = field.with_metadata(Metadata::from([(
            TIME_INDEX_KEY.to_string(),
            "true".to_string(),
        )]));
        let column_schema = ColumnSchema::try_from(&field).unwrap();
        assert_eq!("test", column_schema.name);
        assert_eq!(
            ConcreteDataType::timestamp_second_datatype(),
            column_schema.data_type
        );
        assert!(!column_schema.is_nullable);
        assert!(column_schema.is_time_index);
        assert!(column_schema.default_constraint.is_none());
        assert_eq!(1, column_schema.metadata().len());

        let field = Field::new("test", ArrowDataType::Int32, false);
        let field = field.with_metadata(Metadata::from([(
            TIME_INDEX_KEY.to_string(),
            "true".to_string(),
        )]));
        let column_schema = ColumnSchema::try_from(&field).unwrap();
        assert_eq!("test", column_schema.name);
        assert_eq!(ConcreteDataType::int32_datatype(), column_schema.data_type);
        assert!(!column_schema.is_nullable);
        assert!(!column_schema.is_time_index);
        assert!(column_schema.default_constraint.is_none());
        assert!(column_schema.metadata.is_empty());
    }

    #[test]
    fn test_compression_options_from_map() {
        let parse = |pairs: &[(&str, &str)]| {
            CompressionOptions::try_from(
                pairs
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect::<HashMap<_, _>>(),
            )
        };

        let options = parse(&[("type", "ZSTD"), ("level", "3"), ("page_size", "8MiB")]).unwrap();
        assert_eq!(
            CompressionOptions {
                compression_type: CompressionType::Zstd,
                level: Some(3),
                page_size: Some(ReadableSize::mb(8)),
                encoding: None,
            },
            options
        );
        // Stored in column metadata; this format must stay readable.
        assert_eq!(
            r#"{"type":"zstd","level":3,"page_size":"8MiB"}"#,
            serde_json::to_string(&options).unwrap()
        );
        assert_eq!(
            options,
            parse(
                &options
                    .to_options_map()
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect::<Vec<_>>()
            )
            .unwrap()
        );

        let odd_size = parse(&[("page_size", "1.25MiB")]).unwrap();
        assert_eq!(
            odd_size,
            parse(&[("page_size", odd_size.to_options_map()["page_size"].as_str())]).unwrap()
        );

        let page_only = parse(&[("page_size", "1MiB")]).unwrap();
        assert_eq!(None, page_only.level);
        assert_eq!(
            r#"{"type":"zstd","page_size":"1MiB"}"#,
            serde_json::to_string(&page_only).unwrap()
        );

        let delta = parse(&[("encoding", "DELTA_BINARY_PACKED")]).unwrap();
        assert_eq!(Some(ColumnEncoding::DeltaBinaryPacked), delta.encoding);
        assert_eq!(
            r#"{"type":"zstd","encoding":"delta_binary_packed"}"#,
            serde_json::to_string(&delta).unwrap()
        );
        assert_eq!(
            delta,
            parse(&[("encoding", delta.to_options_map()["encoding"].as_str())]).unwrap()
        );

        for invalid in [
            &[("type", "lz4")][..],
            &[("level", "0")],
            &[("level", "23")],
            &[("level", "high")],
            &[("page_size", "0")],
            &[("page_size", "large")],
            &[("encoding", "dictionary")],
        ] {
            assert!(parse(invalid).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn test_compression_options_reject_nested_types() {
        let options = CompressionOptions {
            level: Some(3),
            ..Default::default()
        };
        let string_column = ColumnSchema::new("s", ConcreteDataType::string_datatype(), true)
            .with_compression_options(options)
            .unwrap();
        assert_eq!(Some(options), string_column.compression_options().unwrap());

        let struct_type =
            ConcreteDataType::struct_datatype(StructType::new(Arc::new(vec![StructField::new(
                "a".to_string(),
                ConcreteDataType::string_datatype(),
                true,
            )])));
        let list_type =
            ConcreteDataType::list_datatype(Arc::new(ConcreteDataType::string_datatype()));
        for data_type in [struct_type, list_type] {
            assert!(
                ColumnSchema::new("n", data_type, true)
                    .with_compression_options(options)
                    .is_err()
            );
        }
    }

    #[test]
    fn test_delta_encoding_requires_integer_or_timestamp() {
        let options = CompressionOptions {
            encoding: Some(ColumnEncoding::DeltaBinaryPacked),
            ..Default::default()
        };
        for data_type in [
            ConcreteDataType::int32_datatype(),
            ConcreteDataType::uint64_datatype(),
            ConcreteDataType::timestamp_nanosecond_datatype(),
        ] {
            assert!(
                ColumnSchema::new("c", data_type, true)
                    .with_compression_options(options)
                    .is_ok()
            );
        }
        for data_type in [
            ConcreteDataType::string_datatype(),
            ConcreteDataType::float64_datatype(),
        ] {
            assert!(
                ColumnSchema::new("c", data_type, true)
                    .with_compression_options(options)
                    .is_err()
            );
        }
    }

    #[test]
    fn test_skipping_index_options_deserialization() {
        let original_options = "{\"granularity\":1024,\"false-positive-rate-in-10000\":10,\"index-type\":\"BloomFilter\"}";
        let options = serde_json::from_str::<SkippingIndexOptions>(original_options).unwrap();
        assert_eq!(1024, options.granularity);
        assert_eq!(SkippingIndexType::BloomFilter, options.index_type);
        assert_eq!(0.001, options.false_positive_rate());

        let options_str = serde_json::to_string(&options).unwrap();
        assert_eq!(options_str, original_options);
    }

    #[test]
    fn test_skipping_index_options_deserialization_v0_14_to_v0_15() {
        let options = "{\"granularity\":10240,\"index-type\":\"BloomFilter\"}";
        let options = serde_json::from_str::<SkippingIndexOptions>(options).unwrap();
        assert_eq!(10240, options.granularity);
        assert_eq!(SkippingIndexType::BloomFilter, options.index_type);
        assert_eq!(DEFAULT_FALSE_POSITIVE_RATE, options.false_positive_rate());

        let options_str = serde_json::to_string(&options).unwrap();
        assert_eq!(
            options_str,
            "{\"granularity\":10240,\"false-positive-rate-in-10000\":100,\"index-type\":\"BloomFilter\"}"
        );
    }

    #[test]
    fn test_fulltext_options_deserialization() {
        let original_options = "{\"enable\":true,\"analyzer\":\"English\",\"case-sensitive\":false,\"backend\":\"bloom\",\"granularity\":1024,\"false-positive-rate-in-10000\":10}";
        let options = serde_json::from_str::<FulltextOptions>(original_options).unwrap();
        assert!(!options.case_sensitive);
        assert!(options.enable);
        assert_eq!(FulltextBackend::Bloom, options.backend);
        assert_eq!(FulltextAnalyzer::default(), options.analyzer);
        assert_eq!(1024, options.granularity);
        assert_eq!(0.001, options.false_positive_rate());

        let options_str = serde_json::to_string(&options).unwrap();
        assert_eq!(options_str, original_options);
    }

    #[test]
    fn test_fulltext_options_positions() {
        let parse = |pairs: &[(&str, &str)]| {
            FulltextOptions::try_from(
                pairs
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect::<HashMap<_, _>>(),
            )
        };
        let options = parse(&[("backend", "inverted"), ("positions", "TRUE")]).unwrap();
        assert!(options.positions);
        let json = serde_json::to_string(&options).unwrap();
        assert!(json.ends_with(",\"positions\":true}"), "{json}");
        assert!(!parse(&[("backend", "inverted")]).unwrap().positions);
        assert!(parse(&[("backend", "bloom"), ("positions", "true")]).is_err());
        assert!(parse(&[("positions", "true")]).is_err());
        assert!(parse(&[("backend", "inverted"), ("positions", "yes")]).is_err());
        assert!(
            parse(&[
                ("backend", "inverted"),
                ("case_sensitive", "true"),
                ("positions", "true")
            ])
            .is_err()
        );
    }

    #[test]
    fn test_fulltext_options_deserialization_v0_14_to_v0_15() {
        // 0.14 to 0.15
        let options = "{\"enable\":true,\"analyzer\":\"English\",\"case-sensitive\":false,\"backend\":\"bloom\"}";
        let options = serde_json::from_str::<FulltextOptions>(options).unwrap();
        assert!(!options.case_sensitive);
        assert!(options.enable);
        assert_eq!(FulltextBackend::Bloom, options.backend);
        assert_eq!(FulltextAnalyzer::default(), options.analyzer);
        assert_eq!(DEFAULT_GRANULARITY, options.granularity);
        assert_eq!(DEFAULT_FALSE_POSITIVE_RATE, options.false_positive_rate());

        let options_str = serde_json::to_string(&options).unwrap();
        assert_eq!(
            options_str,
            "{\"enable\":true,\"analyzer\":\"English\",\"case-sensitive\":false,\"backend\":\"bloom\",\"granularity\":10240,\"false-positive-rate-in-10000\":100}"
        );
    }
}
