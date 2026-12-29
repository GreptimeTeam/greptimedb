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

//! `COPY ... TO STDOUT WITH (FORMAT arrow)`: Arrow IPC streams over the
//! COPY OUT sub-protocol.
//!
//! The payload is a plain, uncompressed Arrow IPC stream (encapsulated,
//! schema message first, end-of-stream marker last), which is exactly what
//! `COPY ... FROM STDIN WITH (FORMAT arrow)` ([`super::copy_in::arrow`])
//! accepts and what `pyarrow.ipc.open_stream` reads, so an export
//! re-imports byte for byte. COPY message boundaries follow record batching
//! and carry no meaning; clients concatenate them.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use bytes::Bytes;
use common_recordbatch::RecordBatch;
use common_recordbatch::error::Result as RecordBatchResult;
use datafusion::sql::sqlparser::ast::{CopyLegacyCsvOption, CopyLegacyOption, CopyOption};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use datatypes::schema::SchemaRef;
use futures::{Stream, stream};
use pgwire::api::Type;
use pgwire::api::results::{
    CopyCsvOptions, CopyEncoder, CopyResponse, CopyTextOptions, FieldFormat, FieldInfo,
};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::copy::CopyData;
use snafu::IntoError;

use crate::error;
use crate::postgres::types::PgErrorCode;
use crate::postgres::utils::convert_err;

/// Largest `CopyData` message emitted at once. A record batch goes out as
/// one message; this only bounds pathological batch sizes on the wire.
const MAX_CHUNK_BYTES: usize = 32 * 1024 * 1024;

/// The formats `COPY ... TO STDOUT` accepts, with the options they honor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CopyOutFormat {
    /// PostgreSQL's default text format (also named `text` / `txt`).
    Text(DelimitedOptions),
    Csv(DelimitedOptions),
    /// PostgreSQL's binary COPY format (PGCOPY).
    Binary,
    /// An Arrow IPC stream.
    Arrow,
}

/// The options of the delimited formats, text and CSV.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DelimitedOptions {
    /// A single-byte (ASCII) character.
    pub(crate) delimiter: char,
    /// Whether the column names go out as the first line.
    pub(crate) header: bool,
}

impl DelimitedOptions {
    pub(crate) const TEXT: Self = Self {
        delimiter: '\t',
        header: false,
    };
    pub(crate) const CSV: Self = Self {
        delimiter: ',',
        header: false,
    };
}

impl CopyOutFormat {
    /// Resolves the format of a `COPY ... TO STDOUT` from its options, in
    /// either the `WITH (...)` or the pre-9.0 syntax (which psql's `\copy`
    /// forwards verbatim). Option names follow PostgreSQL. Unknown format
    /// names are rejected rather than silently falling back to text, which
    /// would pass a misspelled `FORMAT arrow` off as a text export; options
    /// that cannot be honored are rejected rather than ignored, which would
    /// export in a shape the client did not ask for.
    pub(crate) fn from_options(
        options: &[CopyOption],
        legacy_options: &[CopyLegacyOption],
    ) -> PgWireResult<Self> {
        let mut format = None;
        let mut delimiter = None;
        let mut header = None;
        for option in options {
            match option {
                CopyOption::Format(name) => {
                    set_option(&mut format, name.value.to_ascii_lowercase())?
                }
                CopyOption::Delimiter(c) => set_option(&mut delimiter, *c)?,
                CopyOption::Header(enabled) => set_option(&mut header, *enabled)?,
                other => return Err(unsupported_option(other)),
            }
        }
        for option in legacy_options {
            match option {
                CopyLegacyOption::Binary => set_option(&mut format, "binary".to_string())?,
                CopyLegacyOption::Delimiter(c) => set_option(&mut delimiter, *c)?,
                CopyLegacyOption::Csv(csv_options) => {
                    set_option(&mut format, "csv".to_string())?;
                    for csv_option in csv_options {
                        match csv_option {
                            CopyLegacyCsvOption::Header => set_option(&mut header, true)?,
                            other => return Err(unsupported_option(other)),
                        }
                    }
                }
                other => return Err(unsupported_option(other)),
            }
        }

        let header = header.unwrap_or(false);
        match format.as_deref() {
            None | Some("text") | Some("txt") => Ok(Self::Text(DelimitedOptions {
                delimiter: validate_delimiter(delimiter, DelimitedOptions::TEXT.delimiter, false)?,
                header,
            })),
            Some("csv") => Ok(Self::Csv(DelimitedOptions {
                delimiter: validate_delimiter(delimiter, DelimitedOptions::CSV.delimiter, true)?,
                header,
            })),
            Some("binary") => {
                reject_delimited_options("BINARY", delimiter, header)?;
                Ok(Self::Binary)
            }
            Some("arrow") => {
                reject_delimited_options("ARROW", delimiter, header)?;
                Ok(Self::Arrow)
            }
            Some(other) => Err(pg_error(
                PgErrorCode::Ec0A000,
                format!("COPY TO STDOUT does not support format {other:?}"),
            )),
        }
    }

    /// The row-wise encoding for the formats pgwire encodes field by field;
    /// `None` for Arrow, which goes out as one byte stream.
    pub(crate) fn row(self) -> Option<RowCopyFormat> {
        match self {
            Self::Text(options) => Some(RowCopyFormat::Text(options)),
            Self::Csv(options) => Some(RowCopyFormat::Csv(options)),
            Self::Binary => Some(RowCopyFormat::Binary),
            Self::Arrow => None,
        }
    }
}

fn pg_error(code: PgErrorCode, message: String) -> PgWireError {
    PgWireError::UserError(Box::new(code.to_err_info(message)))
}

fn set_option<T>(slot: &mut Option<T>, value: T) -> PgWireResult<()> {
    if slot.replace(value).is_some() {
        return Err(pg_error(
            PgErrorCode::Ec42601,
            "conflicting or redundant options".to_string(),
        ));
    }
    Ok(())
}

/// Names the option by its leading keywords only: its value can be a secret,
/// such as the string of `CREDENTIALS`, and the error is logged.
fn unsupported_option(option: &impl std::fmt::Display) -> PgWireError {
    let option = option.to_string();
    let name = option
        .split_whitespace()
        .take_while(|word| word.bytes().all(|b| b.is_ascii_uppercase() || b == b'_'))
        .collect::<Vec<_>>()
        .join(" ");
    pg_error(
        PgErrorCode::Ec0A000,
        format!("COPY TO STDOUT does not support option {name}"),
    )
}

/// Applies PostgreSQL's checks on a text or CSV delimiter.
fn validate_delimiter(delimiter: Option<char>, default: char, csv: bool) -> PgWireResult<char> {
    let Some(delimiter) = delimiter else {
        return Ok(default);
    };
    if !delimiter.is_ascii() {
        return Err(pg_error(
            PgErrorCode::Ec0A000,
            "COPY delimiter must be a single one-byte character".to_string(),
        ));
    }
    let invalid = |message: String| Err(pg_error(PgErrorCode::Ec22023, message));
    if delimiter == '\n' || delimiter == '\r' {
        return invalid("COPY delimiter cannot be newline or carriage return".to_string());
    }
    if csv {
        if delimiter == '"' {
            return invalid("COPY delimiter and quote must be different".to_string());
        }
    } else {
        // These would be read back as part of an escape sequence or a value.
        if "\\.abcdefghijklmnopqrstuvwxyz0123456789".contains(delimiter) {
            return invalid(format!("COPY delimiter cannot be \"{delimiter}\""));
        }
        // The text format writes NULL as `\N`.
        if delimiter == 'N' {
            return invalid(
                "COPY delimiter character must not appear in the NULL specification".to_string(),
            );
        }
    }
    Ok(delimiter)
}

fn reject_delimited_options(
    format: &str,
    delimiter: Option<char>,
    header: bool,
) -> PgWireResult<()> {
    let option = if delimiter.is_some() {
        "DELIMITER"
    } else if header {
        "HEADER"
    } else {
        return Ok(());
    };
    Err(pg_error(
        PgErrorCode::Ec42601,
        format!("cannot specify {option} in {format} mode"),
    ))
}

/// The COPY OUT formats encoded row by row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowCopyFormat {
    Text(DelimitedOptions),
    Csv(DelimitedOptions),
    /// PostgreSQL's binary COPY format (PGCOPY).
    Binary,
}

impl RowCopyFormat {
    /// The per-column format code advertised in `CopyOutResponse`.
    pub(crate) fn wire_format_code(self) -> i8 {
        match self {
            Self::Text(_) | Self::Csv(_) => 0,
            Self::Binary => 1,
        }
    }

    /// pgwire's per-row encoder over the PostgreSQL field list.
    pub(crate) fn encoder(self, pg_schema: Arc<Vec<FieldInfo>>) -> CopyEncoder {
        match self {
            Self::Text(options) => CopyEncoder::new_text(
                pg_schema,
                CopyTextOptions {
                    delimiter: options.delimiter.to_string().into(),
                    ..Default::default()
                },
            ),
            Self::Csv(options) => CopyEncoder::new_csv(
                pg_schema,
                CopyCsvOptions {
                    delimiter: options.delimiter.to_string().into(),
                    ..Default::default()
                },
            ),
            Self::Binary => CopyEncoder::new_binary(pg_schema),
        }
    }

    /// The header line with the column names, if the options ask for one.
    pub(crate) fn header(self, pg_schema: &[FieldInfo]) -> PgWireResult<Option<CopyData>> {
        let (Self::Text(options) | Self::Csv(options)) = self else {
            return Ok(None);
        };
        if !options.header {
            return Ok(None);
        }
        // PostgreSQL quotes and escapes the names like text values.
        let names = Arc::new(
            pg_schema
                .iter()
                .map(|field| {
                    FieldInfo::new(
                        field.name().to_string(),
                        None,
                        None,
                        Type::TEXT,
                        FieldFormat::Text,
                    )
                })
                .collect::<Vec<_>>(),
        );
        let mut encoder = self.encoder(names.clone());
        for field in names.iter() {
            encoder.encode_field(&field.name())?;
        }
        Ok(Some(encoder.take_copy()))
    }
}

/// The `CopyOutResponse` carrying an Arrow IPC stream.
///
/// Advertises wire format code 1 (binary), matching the COPY IN Arrow
/// format: drivers branch on the code, and Npgsql's `BeginRawBinaryCopy`
/// refuses a COPY advertised as text. The PGCOPY trailer that pgwire's
/// `CopyResponse::new` appends to every format-1 copy-out must not go out
/// though — the COPY IN Arrow decoder rejects bytes after the end-of-stream
/// marker — and the struct cannot be built directly (`#[non_exhaustive]`).
/// Its fields are public, so start from an empty stream and replace it,
/// discarding the chained trailer.
pub(crate) fn arrow_copy_response<S>(
    num_columns: usize,
    copy_stream: ArrowCopyOutStream<S>,
) -> CopyResponse
where
    S: Stream<Item = RecordBatchResult<RecordBatch>> + Send + Unpin + 'static,
{
    let mut response = CopyResponse::new(1, num_columns, stream::empty());
    response.data_stream = Box::pin(copy_stream);
    response
}

/// Rejects a query that mentions `COPY ... TO STDOUT` but could not be
/// parsed as PostgreSQL, so that no COPY OUT format can be resolved for
/// it. Handing it to GreptimeDB's own parser instead would turn the COPY
/// into its inner query and answer with rows where the client expects a
/// copy-out (and skip the format check altogether).
pub(crate) fn reject_unparsable_copy_to_stdout(sql: &str) -> PgWireResult<()> {
    if contains_copy_to_stdout(sql) {
        return Err(PgWireError::UserError(Box::new(
            PgErrorCode::Ec0A000.to_err_info(
                "COPY ... TO STDOUT cannot be served: the statement, or another statement in \
                 the same simple query, is not valid PostgreSQL syntax, so its COPY format \
                 cannot be resolved; send the COPY as its own query, using PostgreSQL \
                 syntax"
                    .to_string(),
            ),
        )));
    }
    Ok(())
}

/// Whether any statement in `sql` is a `COPY ... TO STDOUT`. The scan
/// works on tokens, so strings and comments never match. A query that
/// cannot even be tokenized is not inspected.
fn contains_copy_to_stdout(sql: &str) -> bool {
    let Ok(tokens) = Tokenizer::new(&GenericDialect {}, sql).tokenize() else {
        return false;
    };
    let tokens: Vec<Token> = tokens
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .collect();
    tokens
        .split(|token| matches!(token, Token::SemiColon))
        .any(is_copy_to_stdout)
}

fn is_copy_to_stdout(statement: &[Token]) -> bool {
    fn keyword(token: &Token, expected: &str) -> bool {
        matches!(token, Token::Word(word)
            if word.quote_style.is_none() && word.value.eq_ignore_ascii_case(expected))
    }
    statement
        .first()
        .is_some_and(|token| keyword(token, "copy"))
        && statement
            .windows(2)
            .any(|pair| keyword(&pair[0], "to") && keyword(&pair[1], "stdout"))
}

/// An Arrow IPC stream of a record batch stream, as COPY OUT chunks: the
/// schema message, then one chunk per record batch, then the
/// end-of-stream marker.
pub(crate) struct ArrowCopyOutStream<S> {
    writer: StreamWriter<Vec<u8>>,
    batches: Pin<Box<S>>,
    /// Encoded bytes not yet handed to the client.
    pending: Bytes,
    /// Set once the end-of-stream marker is written or the stream fails;
    /// the stream ends when `pending` drains.
    finished: bool,
}

impl<S> ArrowCopyOutStream<S>
where
    S: Stream<Item = RecordBatchResult<RecordBatch>> + Send + Unpin + 'static,
{
    /// Fails only if the schema cannot be encoded as Arrow IPC. The schema
    /// message is queued first so clients receive it before any batch.
    pub(crate) fn try_new(schema: SchemaRef, batches: S) -> PgWireResult<Self> {
        let mut writer = StreamWriter::try_new_with_options(
            Vec::new(),
            schema.arrow_schema(),
            IpcWriteOptions::default(),
        )
        .map_err(arrow_err)?;
        let pending = Bytes::from(std::mem::take(writer.get_mut()));
        Ok(Self {
            writer,
            batches: Box::pin(batches),
            pending,
            finished: false,
        })
    }
}

impl<S> Stream for ArrowCopyOutStream<S>
where
    S: Stream<Item = RecordBatchResult<RecordBatch>>,
{
    type Item = PgWireResult<CopyData>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            // Pending bytes go out before the next batch is pulled, so the
            // schema message precedes the first batch and the
            // end-of-stream marker follows the last.
            if !this.pending.is_empty() {
                let chunk = this
                    .pending
                    .slice(..this.pending.len().min(MAX_CHUNK_BYTES));
                this.pending = this.pending.slice(chunk.len()..);
                return Poll::Ready(Some(Ok(CopyData::new(chunk))));
            }
            if this.finished {
                return Poll::Ready(None);
            }

            // Like the row encoders, encoding runs inline: it is bounded by
            // one record batch, which is already materialized.
            match this.batches.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(batch))) => {
                    let batch = batch.into_df_record_batch();
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    if let Err(e) = this.writer.write(&batch) {
                        this.finished = true;
                        return Poll::Ready(Some(Err(arrow_err(e))));
                    }
                    this.pending = Bytes::from(std::mem::take(this.writer.get_mut()));
                }
                Poll::Ready(Some(Err(e))) => {
                    this.finished = true;
                    return Poll::Ready(Some(Err(convert_err(e))));
                }
                Poll::Ready(None) => {
                    let result = this
                        .writer
                        .finish()
                        .map(|()| Bytes::from(std::mem::take(this.writer.get_mut())));
                    this.finished = true;
                    match result {
                        Ok(pending) => this.pending = pending,
                        Err(e) => return Poll::Ready(Some(Err(arrow_err(e)))),
                    }
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

fn arrow_err(e: arrow_schema::ArrowError) -> PgWireError {
    convert_err(error::ArrowSnafu.into_error(e))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, AsArray, RecordBatch as ArrowRecordBatch};
    use arrow::datatypes::{DataType, TimeUnit};
    use arrow::ipc::reader::StreamReader;
    use common_recordbatch::{RecordBatches, SendableRecordBatchStream};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema as GtSchema};
    use datatypes::vectors::{Float64Vector, StringVector, TimestampMillisecondVector};
    use futures::StreamExt;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(GtSchema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
        ]))
    }

    /// One record batch holding `rows`.
    fn batches(schema: SchemaRef, rows: &[(&str, Option<f64>, i64)]) -> SendableRecordBatchStream {
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(StringVector::from(
                    rows.iter()
                        .map(|(host, _, _)| Some(host.to_string()))
                        .collect::<Vec<_>>(),
                )) as _,
                Arc::new(Float64Vector::from(
                    rows.iter().map(|(_, val, _)| *val).collect::<Vec<_>>(),
                )) as _,
                Arc::new(TimestampMillisecondVector::from(
                    rows.iter().map(|(_, _, ts)| Some(*ts)).collect::<Vec<_>>(),
                )) as _,
            ],
        )
        .unwrap();
        RecordBatches::try_new(schema, vec![batch])
            .unwrap()
            .as_stream()
    }

    fn stream_of(
        schema: SchemaRef,
        rows: &[(&str, Option<f64>, i64)],
    ) -> ArrowCopyOutStream<SendableRecordBatchStream> {
        ArrowCopyOutStream::try_new(schema.clone(), batches(schema, rows)).unwrap()
    }

    async fn collect(mut out: ArrowCopyOutStream<SendableRecordBatchStream>) -> Vec<u8> {
        let mut bytes = Vec::new();
        while let Some(chunk) = out.next().await {
            bytes.extend_from_slice(&chunk.unwrap().data);
        }
        bytes
    }

    /// The export must be a standalone IPC stream: schema first, every
    /// batch, then the end-of-stream marker, with nothing after it.
    #[tokio::test]
    async fn test_arrow_copy_out_is_ipc_stream() {
        let bytes = collect(stream_of(
            schema(),
            &[
                ("a", Some(1.5), 1000),
                ("b", None, 2000),
                ("c", Some(3.0), 3000),
            ],
        ))
        .await;

        let reader = StreamReader::try_new(bytes.as_slice(), None).unwrap();
        let fields: Vec<_> = reader
            .schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect();
        assert_eq!(
            fields,
            vec![
                ("host".to_string(), DataType::Utf8),
                ("val".to_string(), DataType::Float64),
                (
                    "ts".to_string(),
                    DataType::Timestamp(TimeUnit::Millisecond, None)
                ),
            ]
        );
        let decoded: Vec<ArrowRecordBatch> = reader.map(|rb| rb.unwrap()).collect();
        assert_eq!(decoded.len(), 1);
        let rb = &decoded[0];
        assert_eq!(rb.num_rows(), 3);
        let hosts = rb
            .column(0)
            .as_string::<i32>()
            .iter()
            .map(|v| v.unwrap().to_string())
            .collect::<Vec<_>>();
        assert_eq!(hosts, vec!["a", "b", "c"]);
        assert!(
            rb.column(1)
                .as_primitive::<arrow::datatypes::Float64Type>()
                .is_null(1)
        );
        let ts = rb
            .column(2)
            .as_primitive::<arrow::datatypes::TimestampMillisecondType>()
            .values();
        assert_eq!(ts, &[1000, 2000, 3000]);
    }

    /// No rows still yields a valid (empty) IPC stream that re-imports as
    /// zero rows.
    #[tokio::test]
    async fn test_arrow_copy_out_empty_is_schema_and_eos() {
        let bytes = collect(stream_of(schema(), &[])).await;
        let mut reader = StreamReader::try_new(bytes.as_slice(), None).unwrap();
        assert_eq!(reader.schema().fields().len(), 3);
        assert!(reader.next().is_none());
    }

    #[tokio::test]
    async fn test_arrow_copy_out_chunks_are_concatenable() {
        let mut out = stream_of(schema(), &[("a", Some(1.0), 1), ("b", Some(2.0), 2)]);
        let mut chunks = Vec::new();
        while let Some(chunk) = out.next().await {
            chunks.push(chunk.unwrap().data.len());
        }
        // Schema message, record batch, end-of-stream marker.
        assert_eq!(chunks.len(), 3, "{chunks:?}");
        assert!(chunks.iter().all(|&len| len <= MAX_CHUNK_BYTES));
        assert!(out.next().await.is_none());
    }

    #[test]
    fn test_copy_out_format_parse() {
        let parse = |name: Option<&str>| {
            let options = name
                .map(|name| CopyOption::Format(name.into()))
                .into_iter()
                .collect::<Vec<_>>();
            CopyOutFormat::from_options(&options, &[])
        };
        let text = CopyOutFormat::Text(DelimitedOptions::TEXT);
        assert_eq!(parse(None).unwrap(), text);
        for name in ["text", "TXT", "txt"] {
            assert_eq!(parse(Some(name)).unwrap(), text, "{name}");
        }
        assert_eq!(
            parse(Some("CSV")).unwrap(),
            CopyOutFormat::Csv(DelimitedOptions::CSV)
        );
        assert_eq!(parse(Some("Binary")).unwrap(), CopyOutFormat::Binary);
        assert_eq!(parse(Some("ARROW")).unwrap(), CopyOutFormat::Arrow);
        let err = parse(Some("parquet")).unwrap_err();
        assert!(
            err.to_string()
                .contains("does not support format \"parquet\""),
            "{err}"
        );
    }

    #[test]
    fn test_copy_out_row_formats() {
        let text = DelimitedOptions::TEXT;
        let csv = DelimitedOptions::CSV;
        assert_eq!(
            CopyOutFormat::Text(text).row(),
            Some(RowCopyFormat::Text(text))
        );
        assert_eq!(CopyOutFormat::Csv(csv).row(), Some(RowCopyFormat::Csv(csv)));
        assert_eq!(CopyOutFormat::Binary.row(), Some(RowCopyFormat::Binary));
        assert_eq!(CopyOutFormat::Arrow.row(), None);

        assert_eq!(RowCopyFormat::Text(text).wire_format_code(), 0);
        assert_eq!(RowCopyFormat::Csv(csv).wire_format_code(), 0);
        assert_eq!(RowCopyFormat::Binary.wire_format_code(), 1);
    }

    /// The response is advertised as binary, like COPY IN Arrow, but the
    /// PGCOPY trailer pgwire appends to format-1 copy-outs must not go out:
    /// the bytes must be exactly the IPC stream, ending at its marker.
    #[tokio::test]
    async fn test_arrow_copy_response_is_binary_without_trailer() {
        let rows = &[("a", Some(1.0), 1), ("b", Some(2.0), 2)];
        let bare = collect(stream_of(schema(), rows)).await;
        // The stream ends with the 8-byte IPC end-of-stream marker.
        assert_eq!(
            &bare[bare.len() - 8..],
            [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]
        );

        let mut response = arrow_copy_response(3, stream_of(schema(), rows));
        assert_eq!(response.format, 1);
        assert_eq!(response.columns, 3);
        let mut sent = Vec::new();
        while let Some(chunk) = response.data_stream.next().await {
            sent.extend_from_slice(&chunk.unwrap().data);
        }
        // Exactly the stream: pgwire's chained PGCOPY trailer is not sent.
        assert_eq!(sent, bare);
    }

    #[test]
    fn test_contains_copy_to_stdout() {
        for sql in [
            "COPY (SELECT 1) TO STDOUT",
            "copy (select 1) to stdout with (format csv)",
            "CREATE TABLE t (ts TIMESTAMP TIME INDEX); COPY (SELECT 1) TO STDOUT; INSERT INTO t VALUES (1)",
            "-- leading comment\nCOPY (SELECT 1) TO STDOUT",
            "COPY (SELECT 'a; b') TO STDOUT (FORMAT arrow)",
            "COPY t TO STDOUT",
        ] {
            assert!(contains_copy_to_stdout(sql), "{sql}");
        }
        for sql in [
            "SELECT 1",
            "COPY t TO '/tmp/x.csv' WITH (FORMAT csv)",
            "COPY t FROM STDIN WITH (FORMAT csv)",
            "INSERT INTO t VALUES ('COPY (SELECT 1) TO STDOUT')",
            "SELECT 'to stdout' AS note FROM t",
            "-- COPY (SELECT 1) TO STDOUT\nSELECT 1",
            "/* COPY (SELECT 1) TO STDOUT */ SELECT 1",
            "COPY t TO stdout_file",
        ] {
            assert!(!contains_copy_to_stdout(sql), "{sql}");
        }
        // Not even tokenizable: left to the regular SQL path.
        assert!(!contains_copy_to_stdout("SELECT 'unterminated"));
    }

    #[test]
    fn test_reject_unparsable_copy_to_stdout() {
        assert!(reject_unparsable_copy_to_stdout("SELECT 1; COPY t FROM STDIN").is_ok());
        let err = reject_unparsable_copy_to_stdout(
            "CREATE TABLE t (ts TIMESTAMP TIME INDEX); COPY (SELECT 1) TO STDOUT",
        )
        .unwrap_err();
        assert_eq!(err.code(), "0A000");
        assert!(
            err.to_string()
                .contains("COPY ... TO STDOUT cannot be served"),
            "{err}"
        );
    }
}
