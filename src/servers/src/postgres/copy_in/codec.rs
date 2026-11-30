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

//! The COPY FROM STDIN formats.
//!
//! [`CopyFormat`] is the closed, explicit set of supported formats — a
//! small enum over the real implementations rather than a generic
//! format framework. Each variant carries its validated options and
//! its rules are stated where they apply: a variant's match arms in
//! the copy lifecycle (see the parent module) decide whether a target
//! table is required, how the `CopyData` bytes are consumed, and which
//! existing ingestion pipeline completes the copy. Adding a format is
//! a normal extension: a new variant plus its arms.
//!
//! # Parsing and conversion
//!
//! Table-bound formats parse incrementally through a [`RecordParser`]:
//! it consumes raw `CopyData` bytes and emits complete, insertable
//! rows — one [`ParsedRow`] per record, in the order of the targeted
//! columns. `csv` delegates splitting and typed conversion to
//! arrow-csv's incremental decoder (the engine behind
//! `COPY ... FROM 'file.csv'`) and turns decoded batches into rows
//! with the shared `api::helper::vectors_to_rows`.
//!
//! Formats that delegate to an existing ingestion pipeline (the
//! influxdb line protocol) do not parse here at all: the whole payload
//! is buffered as one bounded request body and completed through that
//! pipeline, so record boundaries and values stay with the pipeline's
//! own parser.
//!
//! # Options
//!
//! The `WITH (...)` clause is open: every `KEY value` entry the client
//! writes is collected into a [`CopyOptionSet`] (see `options`)
//! regardless of whether any format understands it — the statement is
//! parsed textually (see `parse`) precisely so options beyond
//! sqlparser's COPY grammar can reach the formats. A format builder
//! takes the options it understands (`take_string`,
//! `take_single_byte`, `take_flag`, or raw `take_value` for
//! format-specific shapes) and rejects the rest with
//! `reject_leftovers`.

use datatypes::data_type::DataType;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use pgwire::error::PgWireResult;

use crate::postgres::copy_in::arrow::ArrowOptions;
use crate::postgres::copy_in::csv::CsvCodec;
use crate::postgres::copy_in::influxdb::InfluxdbOptions;
use crate::postgres::copy_in::jsonl::JsonlCodec;
use crate::postgres::copy_in::otlp::OtlpOptions;
use crate::postgres::copy_in::prom_write::PromWriteOptions;
use crate::postgres::copy_in::unsupported;

/// A resolved COPY FROM STDIN format with its validated options.
#[derive(Debug, Clone)]
pub(super) enum CopyFormat {
    /// Table-bound CSV: records are parsed incrementally against the
    /// targeted table's columns and inserted in batches.
    Csv(CsvCodec),
    /// Table-bound newline-delimited JSON: objects decode against the
    /// targeted table's columns through arrow-json, the engine behind
    /// file-based `COPY ... FROM 'file.json'`.
    Jsonl(JsonlCodec),
    /// Table-bound Arrow IPC stream, completed batch-by-batch through Flight's
    /// bulk ingestion handler. Advertises binary wire format code 1.
    Arrow(ArrowOptions),
    /// Table-less influxdb line protocol: the whole payload is one
    /// bounded request body, completed through the line-protocol
    /// pipeline the HTTP write endpoints use (one COPY statement is one
    /// ingestion request; streaming ingest is not supported).
    Influxdb(InfluxdbOptions),
    /// **Binary** OTLP (optionally table-targeted for logs/traces):
    /// one `ExportMetricsServiceRequest`,
    /// `ExportTraceServiceRequest` or `ExportLogsServiceRequest`
    /// protobuf message, buffered whole and completed through the
    /// matching OTLP pipeline the OTLP/HTTP endpoints use. Advertises
    /// wire format code 1.
    Otlp(OtlpOptions),
    /// Table-less, **binary** Prometheus Remote Write: one request body
    /// (v1 or v2, compressed protobuf), buffered whole and completed
    /// through the same ingestion core the `/v1/prometheus/write`
    /// endpoint runs. Advertises wire format code 1.
    PromWrite(PromWriteOptions),
}

impl CopyFormat {
    /// The canonical format name, used in error messages.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            CopyFormat::Csv(_) => "csv",
            CopyFormat::Jsonl(_) => "jsonl",
            CopyFormat::Arrow(_) => "arrow",
            CopyFormat::Influxdb(_) => "influxdb",
            CopyFormat::Otlp(_) => "otlp",
            CopyFormat::PromWrite(_) => "promwrite",
        }
    }
}

/// A table-bound COPY format: records decode against the targeted
/// table's columns into insertable rows (csv, jsonl). Implemented by
/// the codec config structs; the copy lifecycle treats these row-based
/// formats identically through it. Arrow IPC uses a separate bulk-ingestion path.
pub(crate) trait TableBoundCodec: Send + Sync {
    /// The canonical format name, for logs.
    fn name(&self) -> &'static str;
    /// Validates that a column of `data_type` can be ingested.
    fn check_column_type(&self, data_type: &ConcreteDataType) -> PgWireResult<()>;
    /// Creates the stateful parser for one copy stream over the
    /// targeted columns (in COPY field order). `timezone` is the
    /// session timezone for offset-free timestamp strings.
    fn create_parser(
        &self,
        columns: &[ColumnSchema],
        timezone: &str,
    ) -> PgWireResult<Box<dyn RecordParser + Send>>;
}

/// The column types the arrow-based decoders (csv, jsonl) can decode
/// against; shared by both codecs' [`TableBoundCodec::check_column_type`].
/// `format` names the codec in the error.
pub(super) fn check_arrow_column_type(
    data_type: &ConcreteDataType,
    format: &str,
) -> PgWireResult<()> {
    let supported = matches!(
        data_type,
        ConcreteDataType::Boolean(_)
            | ConcreteDataType::Int8(_)
            | ConcreteDataType::Int16(_)
            | ConcreteDataType::Int32(_)
            | ConcreteDataType::Int64(_)
            | ConcreteDataType::UInt8(_)
            | ConcreteDataType::UInt16(_)
            | ConcreteDataType::UInt32(_)
            | ConcreteDataType::UInt64(_)
            | ConcreteDataType::Float32(_)
            | ConcreteDataType::Float64(_)
            | ConcreteDataType::String(_)
            | ConcreteDataType::Date(_)
            | ConcreteDataType::Timestamp(_)
            | ConcreteDataType::Decimal128(_)
    );
    if !supported {
        return Err(unsupported(format!(
            "column type \"{}\" is not supported by format {format}",
            data_type.name()
        )));
    }
    Ok(())
}

/// A parsed, insertable row: one gRPC value per targeted column, in COPY
/// field order. Every parser emits these directly, whatever mechanism it
/// used to produce them.
pub(super) type ParsedRow = api::v1::Row;

/// Incremental parser of one COPY FROM STDIN stream.
///
/// The wire protocol delivers the payload as an arbitrary sequence of
/// `CopyData` chunks; implementations keep state across [`Self::decode`]
/// calls because records (and even single fields) may span chunk boundaries.
/// The caller reserves memory before decoding and drains each full batch before
/// supplying more input, even when one CopyData message contains many batches.
pub(super) trait RecordParser: Send {
    /// Returns the input prefix to decode and the bytes to charge for it.
    /// CSV conservatively charges everything; JSON discounts discarded whitespace.
    fn plan_input(&self, data: &[u8], budget: usize) -> (usize, usize) {
        let len = data.len().min(budget);
        (len, len)
    }

    /// Consumes at most one batch, returning the number of input bytes consumed.
    /// An empty input signals EOF for parsers that need it to finalize a record.
    fn decode(&mut self, data: &[u8]) -> PgWireResult<usize>;
    /// Whether a complete batch is ready to flush.
    fn is_full(&self) -> bool;
    /// Converts the buffered batch into rows. Only valid at a full batch or EOF.
    fn flush(&mut self) -> PgWireResult<Vec<ParsedRow>>;

    fn finish(&mut self) -> PgWireResult<Vec<ParsedRow>> {
        self.decode(&[])?;
        self.flush()
    }

    /// Convenience for parser tests. Production drains one batch at a time.
    #[cfg(test)]
    fn feed(&mut self, mut data: &[u8]) -> PgWireResult<Vec<ParsedRow>> {
        let mut rows = Vec::new();
        while !data.is_empty() {
            let consumed = self.decode(data)?;
            data = &data[consumed..];
            if self.is_full() {
                rows.extend(self.flush()?);
            }
        }
        Ok(rows)
    }
}
