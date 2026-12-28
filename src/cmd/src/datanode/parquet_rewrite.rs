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

use std::fs::File;
use std::path::{Path, PathBuf};

use clap::Parser;
use datatypes::arrow::record_batch::RecordBatchReader;
use mito2::sst::parquet::float_nan::{FloatNanTracker, PARQUET_FLOAT_NAN_ROW_GROUPS_KEY};
use mito2::sst::parquet::metadata::DEDUPED_SST_KEY;
use mito2::sst::parquet::{
    MAX_ROW_GROUP_VALUE_BYTES_KEY, MAX_ROW_VALUE_WIDTH_KEY, RowGroupValueBytes,
};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{BrotliLevel, Compression, Encoding, GzipLevel, ZstdLevel};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::FileReader;
use parquet::file::serialized_reader::SerializedFileReader;
use parquet::schema::types::ColumnPath;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;

use crate::datanode::tool_util::{extract_region_metadata, load_local_parquet_metadata};
use crate::error;

/// Read and rewrite a parquet file with different writer properties.
#[derive(Debug, Parser)]
pub struct ParquetRewriteCommand {
    /// Path to input parquet file.
    #[clap(long, value_name = "FILE")]
    input: PathBuf,

    /// Path to output parquet file in rewrite mode.
    #[clap(long, value_name = "FILE")]
    output: Option<PathBuf>,

    /// Path to writer properties TOML in rewrite mode.
    #[clap(long, value_name = "FILE")]
    properties: Option<PathBuf>,

    /// Dump writer properties TOML inferred from the input parquet file.
    #[clap(long, value_name = "FILE")]
    dump_properties: Option<PathBuf>,

    /// Number of rows per record batch.
    #[clap(long)]
    batch_size: Option<usize>,

    /// Overwrite output files.
    #[clap(long, default_value_t = false)]
    overwrite: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
struct RewriteProperties {
    writer: WriterConfig,
    columns: Vec<ColumnConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(default, deny_unknown_fields)]
struct WriterConfig {
    dictionary_enabled: Option<bool>,
    compression: Option<CompressionConfig>,
    compression_level: Option<u32>,
    encoding: Option<EncodingConfig>,
    max_row_group_row_count: Option<usize>,
    data_page_size_limit: Option<usize>,
    data_page_row_count_limit: Option<usize>,
    dictionary_page_size_limit: Option<usize>,
    column_index_truncate_length: Option<usize>,
    statistics_truncate_length: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
struct ColumnConfig {
    path: Vec<String>,
    dictionary_enabled: Option<bool>,
    compression: Option<CompressionConfig>,
    compression_level: Option<u32>,
    encoding: Option<EncodingConfig>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum CompressionConfig {
    Uncompressed,
    Snappy,
    Gzip,
    Lzo,
    Brotli,
    Lz4,
    Zstd,
    Lz4Raw,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum EncodingConfig {
    Plain,
    DeltaBinaryPacked,
    DeltaLengthByteArray,
    DeltaByteArray,
    ByteStreamSplit,
}

impl ParquetRewriteCommand {
    pub async fn run(&self) -> error::Result<()> {
        match (&self.dump_properties, &self.output, &self.properties) {
            (Some(path), None, None) => self.dump_properties(path),
            (None, Some(output), Some(properties)) => self.rewrite(output, properties),
            (Some(_), Some(_), _) | (Some(_), _, Some(_)) => illegal_config(
                "use either --dump-properties or rewrite mode, not both".to_string(),
            ),
            (None, _, _) => illegal_config(
                "rewrite mode requires --output and --properties; config dump mode requires --dump-properties".to_string(),
            ),
        }
    }

    fn dump_properties(&self, path: &Path) -> error::Result<()> {
        ensure_distinct_paths(&self.input, path)?;
        ensure_can_write(path, self.overwrite)?;
        let metadata = load_local_parquet_metadata(&self.input)?;
        let properties = infer_rewrite_properties(&metadata);
        let content = toml::to_string_pretty(&properties).map_err(|e| {
            error::IllegalConfigSnafu {
                msg: format!("failed to serialize writer properties: {e}"),
            }
            .build()
        })?;
        std::fs::write(path, content).context(error::FileIoSnafu)?;
        println!("Wrote writer properties to {}", path.display());
        Ok(())
    }

    fn rewrite(&self, output: &Path, properties: &Path) -> error::Result<()> {
        ensure_distinct_paths(&self.input, output)?;
        ensure_can_write(output, self.overwrite)?;

        let props = load_rewrite_properties(properties)?;
        let input_reader = SerializedFileReader::new(open_file(&self.input)?)
            .map_err(|e| parquet_error("read source parquet metadata", &self.input, e))?;
        let mut key_value_metadata = input_reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .cloned();
        // The decoded value sizes of row groups depend on the row group boundaries, which the
        // rewrite may change. Recompute them for the output instead of copying them.
        let had_value_bytes = key_value_metadata.as_mut().is_some_and(|kvs| {
            let len = kvs.len();
            kvs.retain(|kv| !is_row_group_value_bytes_key(&kv.key));
            kvs.len() != len
        });
        if let Some(kvs) = &mut key_value_metadata {
            // Only the folding writers can certify uniqueness. These input
            // bytes may have been edited while retaining the original footer.
            kvs.retain(|kv| kv.key != DEDUPED_SST_KEY);
            // The row groups with NaN values depend on the row group boundaries too.
            kvs.retain(|kv| kv.key != PARQUET_FLOAT_NAN_ROW_GROUPS_KEY);
        }
        // The NaN values of an SST are listed again even if the input doesn't list any: it may
        // come from a version that didn't. Other parquet files have no use for the list.
        let region_metadata =
            extract_region_metadata(&self.input.display().to_string(), input_reader.metadata())
                .ok();

        let mut reader_builder = ParquetRecordBatchReaderBuilder::try_new(open_file(&self.input)?)
            .map_err(|e| parquet_error("open source parquet", &self.input, e))?;
        if let Some(batch_size) = self.batch_size {
            if batch_size == 0 {
                return illegal_config("--batch-size must be greater than 0".to_string());
            }
            reader_builder = reader_builder.with_batch_size(batch_size);
        }
        let reader = reader_builder
            .build()
            .map_err(|e| parquet_error("build parquet reader", &self.input, e))?;
        let schema = reader.schema();

        let writer_props = build_writer_properties(props, key_value_metadata)?;
        // The rewrite never sets `max_row_group_bytes`, so row groups are cut by row count only.
        let row_group_rows = writer_props.max_row_group_row_count().unwrap_or(usize::MAX);
        let mut value_bytes = had_value_bytes.then(|| RowGroupValueBytes::new(row_group_rows));
        let mut float_nan_tracker = region_metadata
            .as_ref()
            .map(|metadata| FloatNanTracker::new(metadata, &schema, row_group_rows));
        let mut writer = ArrowWriter::try_new(create_file(output)?, schema, Some(writer_props))
            .map_err(|e| parquet_error("create parquet writer", output, e))?;

        for batch in reader {
            let batch =
                batch.map_err(|e| parquet_error("read parquet batch", &self.input, e.into()))?;
            if let Some(value_bytes) = value_bytes.as_mut() {
                value_bytes.update(&batch);
            }
            if let Some(tracker) = float_nan_tracker.as_mut() {
                tracker.update(&batch);
            }
            writer
                .write(&batch)
                .map_err(|e| parquet_error("write parquet batch", output, e))?;
        }
        for kv in value_bytes
            .map(RowGroupValueBytes::into_key_values)
            .unwrap_or_default()
        {
            writer.append_key_value_metadata(kv);
        }
        if let Some(kv) = float_nan_tracker.and_then(FloatNanTracker::into_key_value) {
            writer.append_key_value_metadata(kv);
        }
        writer
            .close()
            .map_err(|e| parquet_error("close parquet writer", output, e))?;

        println!("Wrote parquet file to {}", output.display());
        Ok(())
    }
}

fn is_row_group_value_bytes_key(key: &str) -> bool {
    key == MAX_ROW_GROUP_VALUE_BYTES_KEY || key == MAX_ROW_VALUE_WIDTH_KEY
}

fn infer_rewrite_properties(metadata: &ParquetMetaData) -> RewriteProperties {
    let is_greptime_sst = metadata
        .file_metadata()
        .key_value_metadata()
        .is_some_and(|key_values| {
            key_values
                .iter()
                .any(|key_value| key_value.key == mito2::sst::parquet::PARQUET_METADATA_KEY)
        });
    let truncate_length = is_greptime_sst.then_some(0);
    let first_column = metadata
        .row_groups()
        .first()
        .and_then(|row_group| row_group.columns().first());
    let compression = first_column.map(|column| compression_to_config(column.compression()));
    let max_row_group_row_count = metadata
        .row_groups()
        .first()
        .and_then(|row_group| usize::try_from(row_group.num_rows()).ok());
    let dictionary_enabled = first_column
        .map(|column| column.dictionary_page_offset().is_some())
        .or(Some(true));

    let columns = metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .enumerate()
        .map(|(idx, column)| {
            let first_chunk = metadata
                .row_groups()
                .first()
                .and_then(|row_group| row_group.columns().get(idx));
            ColumnConfig {
                path: column.path().parts().to_vec(),
                dictionary_enabled: first_chunk
                    .map(|chunk| chunk.dictionary_page_offset().is_some()),
                compression: first_chunk.map(|chunk| compression_to_config(chunk.compression())),
                compression_level: None,
                encoding: first_chunk.and_then(infer_data_encoding),
            }
        })
        .collect();

    RewriteProperties {
        writer: WriterConfig {
            dictionary_enabled,
            compression,
            compression_level: None,
            encoding: first_column.and_then(infer_data_encoding),
            max_row_group_row_count,
            data_page_size_limit: None,
            data_page_row_count_limit: None,
            dictionary_page_size_limit: None,
            column_index_truncate_length: truncate_length,
            statistics_truncate_length: truncate_length,
        },
        columns,
    }
}

fn load_rewrite_properties(path: &Path) -> error::Result<RewriteProperties> {
    let content = std::fs::read_to_string(path).context(error::FileIoSnafu)?;
    toml::from_str(&content).map_err(|e| {
        error::IllegalConfigSnafu {
            msg: format!("failed to parse writer properties {}: {e}", path.display()),
        }
        .build()
    })
}

fn build_writer_properties(
    config: RewriteProperties,
    key_value_metadata: Option<Vec<parquet::file::metadata::KeyValue>>,
) -> error::Result<WriterProperties> {
    let mut builder = WriterProperties::builder().set_key_value_metadata(key_value_metadata);
    let writer_compression = config.writer.compression;
    if let Some(dictionary_enabled) = config.writer.dictionary_enabled {
        builder = builder.set_dictionary_enabled(dictionary_enabled);
    }
    match (writer_compression, config.writer.compression_level) {
        (Some(compression), level) => {
            builder = builder.set_compression(to_parquet_compression(compression, level)?);
        }
        (None, Some(_)) => {
            return illegal_config(
                "writer compression_level requires writer compression".to_string(),
            );
        }
        (None, None) => {}
    }
    if let Some(encoding) = config.writer.encoding {
        builder = builder.set_encoding(to_parquet_encoding(encoding));
    }
    if let Some(max_row_group_row_count) = config.writer.max_row_group_row_count {
        if max_row_group_row_count == 0 {
            return illegal_config("max_row_group_row_count must be greater than 0".to_string());
        }
        builder = builder.set_max_row_group_row_count(Some(max_row_group_row_count));
    }
    if let Some(data_page_size_limit) = config.writer.data_page_size_limit {
        builder = builder.set_data_page_size_limit(data_page_size_limit);
    }
    if let Some(data_page_row_count_limit) = config.writer.data_page_row_count_limit {
        builder = builder.set_data_page_row_count_limit(data_page_row_count_limit);
    }
    if let Some(dictionary_page_size_limit) = config.writer.dictionary_page_size_limit {
        builder = builder.set_dictionary_page_size_limit(dictionary_page_size_limit);
    }
    if let Some(column_index_truncate_length) = config.writer.column_index_truncate_length {
        builder = builder.set_column_index_truncate_length(
            (column_index_truncate_length > 0).then_some(column_index_truncate_length),
        );
    }
    if let Some(statistics_truncate_length) = config.writer.statistics_truncate_length {
        builder = builder.set_statistics_truncate_length(
            (statistics_truncate_length > 0).then_some(statistics_truncate_length),
        );
    }

    for column in config.columns {
        if column.path.is_empty() {
            return illegal_config("column path must not be empty".to_string());
        }
        let path = ColumnPath::new(column.path);
        if let Some(dictionary_enabled) = column.dictionary_enabled {
            builder = builder.set_column_dictionary_enabled(path.clone(), dictionary_enabled);
        }
        if column.compression.is_some() || column.compression_level.is_some() {
            let Some(compression) = column.compression.or(writer_compression) else {
                return illegal_config(format!(
                    "compression_level for column {} requires column or writer compression",
                    path.string()
                ));
            };
            builder = builder.set_column_compression(
                path.clone(),
                to_parquet_compression(compression, column.compression_level)?,
            );
        }
        if let Some(encoding) = column.encoding {
            builder = builder.set_column_encoding(path, to_parquet_encoding(encoding));
        }
    }

    Ok(builder.build())
}

fn ensure_distinct_paths(input: &Path, output: &Path) -> error::Result<()> {
    if input == output {
        return illegal_config(format!(
            "input and output paths must be different: {}",
            input.display()
        ));
    }
    Ok(())
}

fn ensure_can_write(path: &Path, overwrite: bool) -> error::Result<()> {
    if !overwrite && path.exists() {
        return illegal_config(format!(
            "{} already exists; pass --overwrite to replace it",
            path.display()
        ));
    }
    Ok(())
}

fn open_file(path: &Path) -> error::Result<File> {
    File::open(path).context(error::FileIoSnafu)
}

fn create_file(path: &Path) -> error::Result<File> {
    File::create(path).context(error::FileIoSnafu)
}

fn illegal_config<T>(msg: String) -> error::Result<T> {
    error::IllegalConfigSnafu { msg }.fail()
}

fn parquet_error(
    action: &'static str,
    path: &Path,
    error: parquet::errors::ParquetError,
) -> error::Error {
    error::IllegalConfigSnafu {
        msg: format!("{action} failed for {}: {error}", path.display()),
    }
    .build()
}

fn to_parquet_compression(
    compression: CompressionConfig,
    level: Option<u32>,
) -> error::Result<Compression> {
    if level.is_some()
        && !matches!(
            compression,
            CompressionConfig::Gzip | CompressionConfig::Brotli | CompressionConfig::Zstd
        )
    {
        return illegal_config(format!(
            "compression level is not supported for {}",
            compression.name()
        ));
    }

    Ok(match compression {
        CompressionConfig::Uncompressed => Compression::UNCOMPRESSED,
        CompressionConfig::Snappy => Compression::SNAPPY,
        CompressionConfig::Gzip => Compression::GZIP(match level {
            Some(level) => GzipLevel::try_new(level).map_err(|e| {
                error::IllegalConfigSnafu {
                    msg: format!("invalid gzip compression level {level}: {e}"),
                }
                .build()
            })?,
            None => GzipLevel::default(),
        }),
        CompressionConfig::Lzo => Compression::LZO,
        CompressionConfig::Brotli => Compression::BROTLI(match level {
            Some(level) => BrotliLevel::try_new(level).map_err(|e| {
                error::IllegalConfigSnafu {
                    msg: format!("invalid brotli compression level {level}: {e}"),
                }
                .build()
            })?,
            None => BrotliLevel::default(),
        }),
        CompressionConfig::Lz4 => Compression::LZ4,
        CompressionConfig::Zstd => Compression::ZSTD(match level {
            Some(level) => {
                let converted_level = i32::try_from(level).map_err(|e| {
                    error::IllegalConfigSnafu {
                        msg: format!("invalid zstd compression level {level}: {e}"),
                    }
                    .build()
                })?;
                ZstdLevel::try_new(converted_level).map_err(|e| {
                    error::IllegalConfigSnafu {
                        msg: format!("invalid zstd compression level {level}: {e}"),
                    }
                    .build()
                })?
            }
            None => ZstdLevel::default(),
        }),
        CompressionConfig::Lz4Raw => Compression::LZ4_RAW,
    })
}

impl CompressionConfig {
    fn name(self) -> &'static str {
        match self {
            CompressionConfig::Uncompressed => "uncompressed",
            CompressionConfig::Snappy => "snappy",
            CompressionConfig::Gzip => "gzip",
            CompressionConfig::Lzo => "lzo",
            CompressionConfig::Brotli => "brotli",
            CompressionConfig::Lz4 => "lz4",
            CompressionConfig::Zstd => "zstd",
            CompressionConfig::Lz4Raw => "lz4-raw",
        }
    }
}

fn to_parquet_encoding(encoding: EncodingConfig) -> Encoding {
    match encoding {
        EncodingConfig::Plain => Encoding::PLAIN,
        EncodingConfig::DeltaBinaryPacked => Encoding::DELTA_BINARY_PACKED,
        EncodingConfig::DeltaLengthByteArray => Encoding::DELTA_LENGTH_BYTE_ARRAY,
        EncodingConfig::DeltaByteArray => Encoding::DELTA_BYTE_ARRAY,
        EncodingConfig::ByteStreamSplit => Encoding::BYTE_STREAM_SPLIT,
    }
}

fn infer_data_encoding(
    column: &parquet::file::metadata::ColumnChunkMetaData,
) -> Option<EncodingConfig> {
    let encodings: Vec<_> = column.encodings().collect();
    if encodings.contains(&Encoding::DELTA_BINARY_PACKED) {
        Some(EncodingConfig::DeltaBinaryPacked)
    } else if encodings.contains(&Encoding::DELTA_LENGTH_BYTE_ARRAY) {
        Some(EncodingConfig::DeltaLengthByteArray)
    } else if encodings.contains(&Encoding::DELTA_BYTE_ARRAY) {
        Some(EncodingConfig::DeltaByteArray)
    } else if encodings.contains(&Encoding::BYTE_STREAM_SPLIT) {
        Some(EncodingConfig::ByteStreamSplit)
    } else if encodings.contains(&Encoding::PLAIN) {
        Some(EncodingConfig::Plain)
    } else {
        None
    }
}

fn compression_to_config(compression: Compression) -> CompressionConfig {
    match compression {
        Compression::UNCOMPRESSED => CompressionConfig::Uncompressed,
        Compression::SNAPPY => CompressionConfig::Snappy,
        Compression::GZIP(_) => CompressionConfig::Gzip,
        Compression::LZO => CompressionConfig::Lzo,
        Compression::BROTLI(_) => CompressionConfig::Brotli,
        Compression::LZ4 => CompressionConfig::Lz4,
        Compression::ZSTD(_) => CompressionConfig::Zstd,
        Compression::LZ4_RAW => CompressionConfig::Lz4Raw,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::SemanticType;
    use datatypes::arrow::array::{
        ArrayRef, Float64Array, Int32Array, RecordBatch, StringArray, TimestampMillisecondArray,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Schema};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use parquet::file::metadata::KeyValue;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn test_dump_and_rewrite_preserves_key_value_metadata_and_disables_dictionary() {
        let dir = tempdir().unwrap();
        let input = dir.path().join("input.parquet");
        let output = dir.path().join("output.parquet");
        write_test_parquet(&input, true, Some("greptime:test"));

        let metadata = load_local_parquet_metadata(&input).unwrap();
        let mut properties = infer_rewrite_properties(&metadata);
        properties.columns[1].dictionary_enabled = Some(false);
        let props_path = dir.path().join("props.toml");
        std::fs::write(&props_path, toml::to_string(&properties).unwrap()).unwrap();

        let command = ParquetRewriteCommand {
            input: input.clone(),
            output: Some(output.clone()),
            properties: Some(props_path),
            dump_properties: None,
            batch_size: Some(2),
            overwrite: false,
        };
        command
            .rewrite(&output, command.properties.as_ref().unwrap())
            .unwrap();

        let rewritten = load_local_parquet_metadata(&output).unwrap();
        assert_eq!(rewritten.file_metadata().num_rows(), 4);
        let key_values = rewritten
            .file_metadata()
            .key_value_metadata()
            .cloned()
            .unwrap_or_default();
        assert!(key_values.iter().any(|kv| kv.key == "greptime:test"));
        assert!(
            rewritten
                .row_groups()
                .iter()
                .all(|row_group| row_group.column(1).dictionary_page_offset().is_none())
        );
    }

    #[test]
    fn test_rewrite_recomputes_row_group_value_bytes() {
        let dir = tempdir().unwrap();
        let input = dir.path().join("input.parquet");
        let output = dir.path().join("output.parquet");
        // 16 rows of one repeated 1 KiB value, in row groups of 4 rows.
        let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, false)]));
        let value = "x".repeat(1024);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![value.as_str(); 16]))],
        )
        .unwrap();
        let mut value_bytes = RowGroupValueBytes::new(4);
        value_bytes.update(&batch);
        let mut metadata = value_bytes.into_key_values();
        metadata.push(KeyValue::new(DEDUPED_SST_KEY.to_string(), None));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .set_key_value_metadata(Some(metadata))
            .build();
        let mut writer =
            ArrowWriter::try_new(File::create(&input).unwrap(), schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let mut properties =
            infer_rewrite_properties(&load_local_parquet_metadata(&input).unwrap());
        properties.writer.max_row_group_row_count = Some(8);
        let props_path = dir.path().join("props.toml");
        std::fs::write(&props_path, toml::to_string(&properties).unwrap()).unwrap();
        let command = ParquetRewriteCommand {
            input,
            output: Some(output.clone()),
            properties: Some(props_path.clone()),
            dump_properties: None,
            batch_size: None,
            overwrite: false,
        };
        command.rewrite(&output, &props_path).unwrap();

        let rewritten = load_local_parquet_metadata(&output).unwrap();
        assert_eq!(2, rewritten.num_row_groups());
        let key_values = rewritten.file_metadata().key_value_metadata().unwrap();
        assert!(key_values.iter().all(|kv| kv.key != DEDUPED_SST_KEY));
        let value_of = |key: &str| {
            let values: Vec<_> = key_values
                .iter()
                .filter(|kv| kv.key == key)
                .map(|kv| kv.value.clone().unwrap())
                .collect();
            assert_eq!(1, values.len());
            values[0].clone()
        };
        // Doubling the row group doubles its decoded value bytes; the width per row is unchanged.
        assert_eq!(
            (8 * 1024).to_string(),
            value_of(MAX_ROW_GROUP_VALUE_BYTES_KEY)
        );
        assert_eq!(1024.to_string(), value_of(MAX_ROW_VALUE_WIDTH_KEY));
    }

    /// Metadata of a region with the float field `v` and the time index `ts`.
    fn float_region_metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("v", ConcreteDataType::float64_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 4,
            });
        builder.build().unwrap()
    }

    /// Writes `values` with row groups of 4 rows, rewrites the file with row groups of 8 rows
    /// and returns the footer entries of the output that list the row groups with NaN.
    fn rewrite_floats(
        values: Vec<f64>,
        region_metadata: Option<&RegionMetadata>,
        footer_value: Option<&str>,
    ) -> Vec<Option<String>> {
        let dir = tempdir().unwrap();
        let input = dir.path().join("input.parquet");
        let output = dir.path().join("output.parquet");
        let num_rows = values.len();
        let batch = RecordBatch::try_from_iter([
            ("v", Arc::new(Float64Array::from(values)) as ArrayRef),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    0..num_rows as i64,
                )),
            ),
        ])
        .unwrap();
        let mut key_values = Vec::new();
        if let Some(region_metadata) = region_metadata {
            key_values.push(KeyValue::new(
                mito2::sst::parquet::PARQUET_METADATA_KEY.to_string(),
                region_metadata.to_json().unwrap(),
            ));
        }
        if let Some(value) = footer_value {
            key_values.push(KeyValue::new(
                PARQUET_FLOAT_NAN_ROW_GROUPS_KEY.to_string(),
                value.to_string(),
            ));
        }
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .set_key_value_metadata(Some(key_values))
            .build();
        let mut writer =
            ArrowWriter::try_new(File::create(&input).unwrap(), batch.schema(), Some(props))
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let mut properties =
            infer_rewrite_properties(&load_local_parquet_metadata(&input).unwrap());
        assert_eq!(Some(4), properties.writer.max_row_group_row_count);
        properties.writer.max_row_group_row_count = Some(8);
        let props_path = dir.path().join("props.toml");
        std::fs::write(&props_path, toml::to_string(&properties).unwrap()).unwrap();
        let command = ParquetRewriteCommand {
            input,
            output: Some(output.clone()),
            properties: Some(props_path.clone()),
            dump_properties: None,
            // The batches don't line up with the row groups.
            batch_size: Some(3),
            overwrite: false,
        };
        command.rewrite(&output, &props_path).unwrap();

        let rewritten = load_local_parquet_metadata(&output).unwrap();
        assert_eq!(num_rows.div_ceil(8), rewritten.num_row_groups());
        rewritten
            .file_metadata()
            .key_value_metadata()
            .into_iter()
            .flatten()
            .filter(|kv| kv.key == PARQUET_FLOAT_NAN_ROW_GROUPS_KEY)
            .map(|kv| kv.value.clone())
            .collect()
    }

    /// The list of row groups with NaN always describes the output, whether the input has a list
    /// or was written by a version without it.
    #[test]
    fn test_rewrite_recomputes_float_nan_row_groups() {
        let region_metadata = float_region_metadata();
        // A positive NaN in row group 1 of the input, and a negative one in row groups 4 and 5.
        let mut values = vec![1.0; 24];
        values[5] = f64::from_bits(0x7ff8_0000_0000_0000);
        values[18] = f64::from_bits(0xfff8_0000_0000_0000);
        values[20] = f64::from_bits(0xfff8_0000_0000_0000);
        let input_value = r#"{"v":1,"row_groups":6,"pos":{"3":[[1,1]]},"neg":{"3":[[4,5]]}}"#;
        let expected = r#"{"v":1,"row_groups":3,"pos":{"3":[[0,0]]},"neg":{"3":[[2,2]]}}"#;
        for footer_value in [Some(input_value), None, Some("not json")] {
            assert_eq!(
                vec![Some(expected.to_string())],
                rewrite_floats(values.clone(), Some(&region_metadata), footer_value),
                "{footer_value:?}"
            );
        }

        // The output has no list if it has no NaN.
        for footer_value in [Some(input_value), None] {
            assert!(rewrite_floats(vec![1.0; 24], Some(&region_metadata), footer_value).is_empty());
        }
        // Without region metadata the file is not an SST, and its list can't be rebuilt.
        for footer_value in [Some(input_value), None] {
            assert!(rewrite_floats(values.clone(), None, footer_value).is_empty());
        }
    }

    #[test]
    fn test_infer_truncation_settings_for_greptime_sst() {
        let dir = tempdir().unwrap();
        let greptime_sst = dir.path().join("greptime.parquet");
        let generic_parquet = dir.path().join("generic.parquet");
        write_test_parquet(
            &greptime_sst,
            true,
            Some(mito2::sst::parquet::PARQUET_METADATA_KEY),
        );
        write_test_parquet(&generic_parquet, true, None);

        let metadata = load_local_parquet_metadata(&greptime_sst).unwrap();
        let config = infer_rewrite_properties(&metadata);
        assert_eq!(Some(0), config.writer.column_index_truncate_length);
        assert_eq!(Some(0), config.writer.statistics_truncate_length);

        let serialized = toml::to_string(&config).unwrap();
        assert!(serialized.contains("column_index_truncate_length = 0"));
        assert!(serialized.contains("statistics_truncate_length = 0"));

        let properties = build_writer_properties(config, None).unwrap();
        assert_eq!(None, properties.column_index_truncate_length());
        assert_eq!(None, properties.statistics_truncate_length());

        let metadata = load_local_parquet_metadata(&generic_parquet).unwrap();
        let config = infer_rewrite_properties(&metadata);
        assert_eq!(None, config.writer.column_index_truncate_length);
        assert_eq!(None, config.writer.statistics_truncate_length);
    }

    #[test]
    fn test_column_compression_level_inherits_writer_compression() {
        let path = ColumnPath::new(vec!["host".to_string()]);
        let config = RewriteProperties {
            writer: WriterConfig {
                compression: Some(CompressionConfig::Zstd),
                compression_level: Some(1),
                ..Default::default()
            },
            columns: vec![ColumnConfig {
                path: vec!["host".to_string()],
                compression_level: Some(3),
                ..Default::default()
            }],
        };

        let properties = build_writer_properties(config, None).unwrap();
        assert_eq!(
            properties.compression(&path),
            Compression::ZSTD(ZstdLevel::try_new(3).unwrap())
        );
    }

    fn write_test_parquet(path: &Path, dictionary_enabled: bool, metadata_key: Option<&str>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("host", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["a", "a", "b", "b"])),
            ],
        )
        .unwrap();
        let key_value_metadata =
            metadata_key.map(|key| vec![KeyValue::new(key.to_string(), "value".to_string())]);
        let props = WriterProperties::builder()
            .set_dictionary_enabled(dictionary_enabled)
            .set_key_value_metadata(key_value_metadata)
            .build();
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
}
