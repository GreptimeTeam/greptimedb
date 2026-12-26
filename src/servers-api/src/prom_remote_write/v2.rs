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

use std::collections::hash_map::Entry;
use std::sync::Arc;

use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
#[cfg(test)]
use api::greptime_proto::io::prometheus::write::v2::BucketSpan;
#[cfg(test)]
use api::greptime_proto::io::prometheus::write::v2::histogram::{Count, ZeroCount};
use api::greptime_proto::io::prometheus::write::v2::{
    Exemplar, Histogram, Metadata, Sample, metadata,
};
#[cfg(test)]
use api::greptime_proto::io::prometheus::write::v2::{Request, TimeSeries};
#[cfg(test)]
use api::v1::ColumnSchema;
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, RowInsertRequest, SemanticType, Value};
use bytes::{Buf, Bytes};
use common_memory_manager::{MemoryGuard, OnExhaustedPolicy};
#[cfg(test)]
use common_query::native_histogram::*;
use common_query::native_histogram::{
    NATIVE_HISTOGRAM_FIELD, encode_native_histogram, native_histogram_column_schema,
};
use common_query::prelude::{greptime_native_histogram, greptime_timestamp, greptime_value};
use pipeline::{ContextOpt, ContextReq};
use prost::encoding::{
    DecodeContext, WireType, decode_key, decode_varint, message, skip_field, uint32,
};
use prost::{DecodeError, Message};
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use table::requests::{
    METADATA_QUALITY_DECLARED, SEMANTIC_METRIC_METADATA_QUALITY, SEMANTIC_METRIC_TYPE,
    SEMANTIC_METRIC_UNIT,
};

use crate::error::{self, Result};
use crate::prom_remote_write::row_builder::PromCtx;
use crate::prom_remote_write::{REMOTE_WRITE_V2_VERSION, decompress_remote_write_body};
#[allow(deprecated)]
use crate::prom_store::{
    DATABASE_LABEL, DATABASE_LABEL_ALT, METRIC_NAME_LABEL, PHYSICAL_TABLE_LABEL,
    PHYSICAL_TABLE_LABEL_ALT, SCHEMA_LABEL,
};
use crate::request_memory_limiter::ServerMemoryLimiter;
use crate::request_memory_metrics::RequestMemoryMetrics;
use crate::row_writer::{self, TableData};
use crate::semantic::{
    METRIC_TYPE_COUNTER, METRIC_TYPE_GAUGE, METRIC_TYPE_GAUGE_HISTOGRAM, METRIC_TYPE_HISTOGRAM,
    METRIC_TYPE_INFO, METRIC_TYPE_STATESET, METRIC_TYPE_SUMMARY, SemanticIndexes,
    openmetrics_unit_to_ucum,
};

type PromTags<'a> = Vec<(&'a str, String)>;
type ResolvedSeriesLabels<'a> = (PromCtx, String, PromTags<'a>);
const TIME_SERIES_LABELS_REFS_TAG: u32 = 1;
const TIME_SERIES_SAMPLES_TAG: u32 = 2;
const TIME_SERIES_HISTOGRAMS_TAG: u32 = 3;
const TIME_SERIES_EXEMPLARS_TAG: u32 = 4;
const TIME_SERIES_METADATA_TAG: u32 = 5;

struct BorrowedRequest<'a> {
    symbols: Vec<&'a str>,
    timeseries: Vec<&'a [u8]>,
}

impl<'a> BorrowedRequest<'a> {
    fn decode(mut buf: &'a [u8]) -> std::result::Result<Self, DecodeError> {
        let mut symbols = Vec::new();
        let mut timeseries = Vec::new();

        while buf.has_remaining() {
            let (tag, wire_type) = decode_key(&mut buf)?;
            match tag {
                4 => {
                    let value =
                        take_length_delimited(wire_type, &mut buf).map_err(|mut error| {
                            error.push("Request", "symbols");
                            error
                        })?;
                    let symbol = std::str::from_utf8(value).map_err(|_| {
                        let mut error =
                            DecodeError::new("invalid string value: data is not UTF-8 encoded");
                        error.push("Request", "symbols");
                        error
                    })?;
                    symbols.push(symbol);
                }
                5 => {
                    let series =
                        take_length_delimited(wire_type, &mut buf).map_err(|mut error| {
                            error.push("Request", "timeseries");
                            error
                        })?;
                    timeseries.push(series);
                }
                _ => skip_field(wire_type, tag, &mut buf, DecodeContext::default())?,
            }
        }

        Ok(Self {
            symbols,
            timeseries,
        })
    }
}

pub struct RemoteWriteV2WriteRequests {
    pub samples: ContextReq,
    pub histograms: ContextReq,
    pub sample_count: u64,
    pub histogram_count: u64,
    pub exemplars: crate::exemplar::ExemplarRequests,
    pub exemplar_count: u64,
    /// Exemplars intentionally discarded because storage is disabled and acknowledged on HTTP success.
    pub discarded_exemplars: u64,
    /// Per-table semantic metadata from the series' inline `Metadata`, folded
    /// into table options at auto-create time.
    pub semantic_index: SemanticIndexes,
    pub memory_guard: Arc<MemoryGuard<RequestMemoryMetrics>>,
}

struct ConversionBudget<'a> {
    limiter: &'a ServerMemoryLimiter,
    guard: MemoryGuard<RequestMemoryMetrics>,
    used_bytes: u64,
    held_bytes: u64,
}

impl<'a> ConversionBudget<'a> {
    fn new(limiter: &'a ServerMemoryLimiter, held_bytes: u64) -> Result<Self> {
        Ok(Self {
            limiter,
            used_bytes: 0,
            held_bytes,
            guard: limiter.try_acquire(0).context(error::InternalSnafu {
                err_msg: "cannot create an empty memory reservation",
            })?,
        })
    }

    fn reserve(&mut self, bytes: Option<usize>) -> Result<()> {
        let required = bytes
            .and_then(|bytes| u64::try_from(bytes).ok())
            .and_then(|bytes| self.used_bytes.checked_add(bytes));
        if let Some(required) = required {
            let granted = self.guard.granted_bytes();
            let additional = required.saturating_sub(granted);
            if additional == 0 {
                self.used_bytes = required;
                return Ok(());
            }
            // Amortize quota updates; cap the chunk size at 1/64 of a finite limit.
            let limit = self.limiter.limit_bytes();
            let (chunk, available) = if limit == 0 {
                (64 * 1024, u64::MAX - granted)
            } else {
                (
                    (64 * 1024).min(limit / 64),
                    limit.saturating_sub(self.limiter.used_bytes()),
                )
            };
            let reservation = additional.max(chunk).min(available).max(additional);
            if self.guard.try_acquire_additional(reservation)
                || (reservation > additional && self.guard.try_acquire_additional(additional))
            {
                self.used_bytes = required;
                return Ok(());
            }
        }
        // The caller drops this attempt before waiting for its entire required quota.
        Err(error::MemoryLimitExceededSnafu.into_error(
            common_memory_manager::Error::MemoryLimitExceeded {
                requested_bytes: required
                    .and_then(|bytes| self.held_bytes.checked_add(bytes))
                    .unwrap_or(u64::MAX),
                limit_bytes: self.limiter.limit_bytes(),
            },
        ))
    }
}

pub async fn decode_remote_write_v2(
    is_zstd: bool,
    body: Bytes,
    store_exemplars: bool,
    limiter: &ServerMemoryLimiter,
    body_reserved_bytes: u64,
) -> Result<RemoteWriteV2WriteRequests> {
    let mut requested_bytes = 0;
    let decode = async {
        loop {
            match decode_remote_write_v2_once(
                is_zstd,
                &body,
                store_exemplars,
                limiter,
                body_reserved_bytes,
            )
            .await
            {
                Err(
                    err @ error::Error::MemoryLimitExceeded {
                        source:
                            common_memory_manager::Error::MemoryLimitExceeded {
                                requested_bytes: required,
                                limit_bytes,
                            },
                        ..
                    },
                ) if required <= limit_bytes => {
                    limiter.check_request_fits(required, body_reserved_bytes)?;
                    if matches!(limiter.policy(), OnExhaustedPolicy::Fail) {
                        return Err(err);
                    }
                    requested_bytes = required;
                    // The attempt is gone; HTTP body permits remain held until the handler returns.
                    tokio::task::yield_now().await;
                    drop(limiter.acquire(required).await?);
                }
                result => return result,
            }
        }
    };
    match limiter.policy() {
        OnExhaustedPolicy::Wait { timeout } => {
            // Another request can take the released permits before our next attempt.
            tokio::time::timeout(timeout, decode)
                .await
                .unwrap_or_else(|_| {
                    Err(error::MemoryLimitExceededSnafu.into_error(
                        common_memory_manager::Error::MemoryAcquireTimeout {
                            requested_bytes,
                            waited: timeout,
                        },
                    ))
                })
        }
        OnExhaustedPolicy::Fail => decode.await,
    }
}

async fn decode_remote_write_v2_once(
    is_zstd: bool,
    body: &[u8],
    store_exemplars: bool,
    limiter: &ServerMemoryLimiter,
    body_reserved_bytes: u64,
) -> Result<RemoteWriteV2WriteRequests> {
    let decode_timer = crate::metrics::METRIC_HTTP_PROM_STORE_CODEC_ELAPSED
        .with_label_values(&["decode", REMOTE_WRITE_V2_VERSION])
        .start_timer();

    // Holds the memory permits for the decompressed bytes until the protobuf
    // decoding and conversion below are finished.
    let buf = decompress_remote_write_body(is_zstd, body, limiter, body_reserved_bytes).await?;
    let mut scratch = ConversionBudget::new(limiter, buf.reserved_bytes())?;
    scratch.reserve(Some(
        conversion_scratch_bytes(&buf, store_exemplars)
            .context(error::DecodePromRemoteRequestSnafu)?,
    ))?;
    let budget = ConversionBudget::new(
        limiter,
        buf.reserved_bytes() + scratch.guard.granted_bytes(),
    )?;
    let request = BorrowedRequest::decode(&buf).context(error::DecodePromRemoteRequestSnafu)?;
    drop(decode_timer);

    let _convert_timer = crate::metrics::METRIC_HTTP_PROM_STORE_CODEC_ELAPSED
        .with_label_values(&["convert", REMOTE_WRITE_V2_VERSION])
        .start_timer();
    convert_remote_write_v2(request, store_exemplars, budget)
}

/// Bounds borrowed-vector capacity and protobuf scratch without charging symbol contents or samples.
fn conversion_scratch_bytes(
    mut buf: &[u8],
    store_exemplars: bool,
) -> std::result::Result<usize, DecodeError> {
    // A one-byte varint can become an i64; Vec growth can double its capacity.
    const PROTOBUF_SCRATCH_EXPANSION: usize = 2 * std::mem::size_of::<i64>();
    // Cover the minimum capacities of the two borrowed vectors.
    let mut bytes = Some(8 * std::mem::size_of::<&[u8]>());
    while buf.has_remaining() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match tag {
            4 | 5 => {
                let value = take_length_delimited(wire_type, &mut buf)?;
                bytes = bytes.and_then(|n| n.checked_add(2 * std::mem::size_of::<&[u8]>()));
                if tag == 5 {
                    let mut series = value;
                    while series.has_remaining() {
                        let before = series.len();
                        let (tag, wire_type) = decode_key(&mut series)?;
                        skip_field(wire_type, tag, &mut series, DecodeContext::default())?;
                        if matches!(
                            tag,
                            TIME_SERIES_LABELS_REFS_TAG | TIME_SERIES_HISTOGRAMS_TAG
                        ) || (store_exemplars && tag == TIME_SERIES_EXEMPLARS_TAG)
                        {
                            let expansion =
                                (before - series.len()).checked_mul(PROTOBUF_SCRATCH_EXPANSION);
                            bytes = bytes.and_then(|n| n.checked_add(expansion?));
                        }
                    }
                }
            }
            _ => skip_field(wire_type, tag, &mut buf, DecodeContext::default())?,
        }
    }
    bytes.ok_or_else(|| DecodeError::new("remote write v2 scratch size overflows usize"))
}

fn convert_remote_write_v2(
    request: BorrowedRequest<'_>,
    store_exemplars: bool,
    mut budget: ConversionBudget<'_>,
) -> Result<RemoteWriteV2WriteRequests> {
    ensure!(
        request.symbols.first().copied() == Some(""),
        error::InvalidPromRemoteRequestSnafu {
            msg: "remote write v2 symbols must start with an empty string".to_string(),
        }
    );

    let mut sample_tables = HashMap::<PromCtx, HashMap<String, TableData>>::new();
    let mut histogram_tables = HashMap::<PromCtx, HashMap<String, TableData>>::new();
    let mut label_names = HashSet::new();
    let mut sample_count_total = 0;
    let mut histogram_count_total = 0;
    let mut exemplar_count_total = 0;
    let mut dropped_exemplars = 0;
    let mut exemplars = crate::exemplar::ExemplarRequests::new();
    let mut labels_refs = Vec::new();
    let mut metadata = Metadata::default();
    let mut scratch = LeafScratch::default();
    let mut semantic_index = SemanticIndexes::default();

    for series in request.timeseries {
        let counts = scan_series(series, &mut labels_refs, &mut metadata)
            .context(error::DecodePromRemoteRequestSnafu)?;
        let retained_exemplars = if store_exemplars {
            counts.exemplars
        } else {
            dropped_exemplars = checked_total(dropped_exemplars, counts.exemplars, "exemplar")?;
            0
        };
        budget.reserve(retained_exemplars.checked_mul(2 * std::mem::size_of::<Exemplar>()))?;

        if counts.samples == 0 && counts.histograms == 0 && retained_exemplars == 0 {
            continue;
        }

        let label_bytes = labels_refs.iter().try_fold(0usize, |bytes, index| {
            bytes.checked_add(request.symbols.get(*index as usize).map_or(0, |s| s.len()))
        });
        budget.reserve(label_bytes.and_then(|bytes| {
            bytes
                .checked_mul(4)?
                .checked_add(labels_refs.len().checked_mul(128)?)
        }))?;
        let (prom_ctx, table_name, mut tags) =
            resolve_series_labels(&request.symbols, &labels_refs, &mut label_names)?;
        let inherited = if retained_exemplars > 0 {
            let mut inherited = crate::exemplar::labels(
                tags.iter()
                    .map(|(key, value)| ((*key).to_string(), value.clone())),
                false,
                |name| !name.is_empty(),
            )?;
            inherited.retain(|_, value| !value.is_empty());
            inherited
        } else {
            Default::default()
        };
        let exemplar_metric = table_name.clone();
        let exemplar_schema = prom_ctx.schema.clone();
        if counts.samples > 0 || counts.histograms > 0 {
            ensure_no_internal_histogram_labels(&tags)?;
            ensure_no_reserved_labels(&tags, counts.samples > 0)?;
            budget.reserve(
                request
                    .symbols
                    .get(metadata.unit_ref as usize)
                    .map_or(Some(0), |unit| unit.len().checked_mul(4)),
            )?;
            record_series_metadata(
                &mut semantic_index,
                &request.symbols,
                &metadata,
                &prom_ctx,
                &table_name,
            )?;
            let has_other_value_type = if counts.samples > 0 {
                counts.histograms > 0
                    || histogram_tables
                        .get(&prom_ctx)
                        .is_some_and(|tables| tables.contains_key(&table_name))
            } else {
                sample_tables
                    .get(&prom_ctx)
                    .is_some_and(|tables| tables.contains_key(&table_name))
            };
            ensure!(
                !has_other_value_type,
                error::InvalidPromRemoteRequestSnafu {
                    msg: format!(
                        "remote write v2 metric `{table_name}` contains both samples and native histograms"
                    ),
                }
            );
        }
        tags.retain(|(_, value)| !value.is_empty());
        let column_count =
            tags.len()
                .checked_add(2)
                .with_context(|| error::InvalidPromRemoteRequestSnafu {
                    msg: "remote write v2 series has too many labels".to_string(),
                })?;
        let existing = if counts.samples > 0 {
            &sample_tables
        } else {
            &histogram_tables
        }
        .get(&prom_ctx)
        .and_then(|tables| tables.get(&table_name));
        let old_columns = existing.map_or(2, TableData::num_columns);
        let old_rows = existing.map_or(0, TableData::num_rows);
        let new_columns = tags
            .iter()
            .filter(|(name, _)| existing.is_none_or(|table| table.column_index(name).is_none()))
            .count();
        let row_count = counts.samples.checked_add(counts.histograms);
        let tag_bytes = tags
            .iter()
            .try_fold(0usize, |bytes, (_, value)| bytes.checked_add(value.len()));
        budget.reserve((|| {
            let rows = row_count?;
            let width = old_columns.checked_add(new_columns)?;
            // Include row capacity, the tag template, and NULL padding of older rows.
            let cells = rows
                .checked_add(1)?
                .checked_mul(width)?
                .checked_add(old_rows.checked_mul(new_columns)?)?;
            let values = cells.checked_mul(2 * std::mem::size_of::<Value>())?;
            let strings = tag_bytes?.checked_mul(rows.checked_add(1)?)?;
            let row_slots = rows.checked_mul(2 * std::mem::size_of::<api::v1::Row>())?;
            let schema = new_columns
                .checked_mul(512)?
                .checked_add(if existing.is_none() { 8192 } else { 0 })?;
            let histograms = if counts.histograms > 0 {
                // A one-byte bucket delta expands into a Value plus decoding scratch.
                counts
                    .histogram_bytes
                    .checked_mul(2 * std::mem::size_of::<Value>() + 32)?
                    .checked_add(
                        counts
                            .histograms
                            .checked_mul(18 * std::mem::size_of::<Value>())?,
                    )?
            } else {
                0
            };
            values
                .checked_add(strings)?
                .checked_add(row_slots)?
                .checked_add(schema)?
                .checked_add(histograms)
        })())?;
        let (writer, row_count) = if counts.samples > 0 {
            (
                Some(SeriesWriter::Samples(get_or_create_table_data(
                    &mut sample_tables,
                    prom_ctx,
                    table_name,
                    column_count,
                    counts.samples,
                ))),
                counts.samples,
            )
        } else if counts.histograms > 0 {
            (
                Some(SeriesWriter::Histograms(get_or_create_table_data(
                    &mut histogram_tables,
                    prom_ctx,
                    table_name,
                    column_count,
                    counts.histograms,
                ))),
                counts.histograms,
            )
        } else {
            (None, 0)
        };

        decode_series_leaves(
            series,
            writer,
            tags,
            row_count,
            store_exemplars,
            &mut scratch,
        )?;
        if !scratch.exemplars.is_empty() {
            let inherited = Arc::new(inherited);
            let exemplar_metric: Arc<str> = exemplar_metric.into();
            for exemplar in scratch.exemplars.drain(..) {
                ensure!(
                    exemplar.labels_refs.len() % 2 == 0,
                    error::InvalidPromRemoteRequestSnafu {
                        msg: "exemplar label references must contain name/value pairs",
                    }
                );
                let exemplar_label_bytes =
                    exemplar
                        .labels_refs
                        .iter()
                        .try_fold(0usize, |bytes, index| {
                            bytes.checked_add(
                                request.symbols.get(*index as usize).map_or(0, |s| s.len()),
                            )
                        });
                // Symbol references can expand into repeated owned labels for every exemplar.
                budget.reserve((|| {
                    label_bytes?
                        .checked_add(exemplar_label_bytes?)?
                        .checked_mul(4)?
                        .checked_add(
                            labels_refs
                                .len()
                                .checked_add(exemplar.labels_refs.len())?
                                .checked_mul(128)?,
                        )?
                        .checked_add(2 * std::mem::size_of::<crate::exemplar::Exemplar>())
                })())?;
                let labels = exemplar
                    .labels_refs
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|pair| {
                        Ok((
                            symbol_ref(&request.symbols, pair[0], "exemplar label")?.to_string(),
                            symbol_ref(&request.symbols, pair[1], "exemplar value")?.to_string(),
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let observation: Result<_> = (|| {
                    Ok(crate::exemplar::Exemplar {
                        metric: exemplar_metric.clone(),
                        series_labels: inherited.clone(),
                        timestamp: crate::exemplar::timestamp_from_millis(exemplar.timestamp)?,
                        value: exemplar.value,
                        labels: crate::exemplar::labels(labels, true, |name| !name.is_empty())?,
                    })
                })();
                let observation = match observation {
                    Ok(observation) => observation,
                    Err(_) => {
                        dropped_exemplars = checked_total(dropped_exemplars, 1, "exemplar")?;
                        continue;
                    }
                };
                exemplars
                    .entry(exemplar_schema.clone())
                    .or_default()
                    .push(observation);
                exemplar_count_total = checked_total(exemplar_count_total, 1, "exemplar")?;
            }
        }
        sample_count_total = checked_total(sample_count_total, counts.samples, "sample")?;
        histogram_count_total =
            checked_total(histogram_count_total, counts.histograms, "histogram")?;
    }

    budget.reserve(crate::exemplar::estimated_row_bytes(
        exemplars.values().map(Vec::as_slice),
    ))?;

    if dropped_exemplars > 0 {
        crate::metrics::EXEMPLARS_DROPPED_TOTAL
            .with_label_values(&["prometheus_v2"])
            .inc_by(dropped_exemplars);
    }

    Ok(RemoteWriteV2WriteRequests {
        samples: into_context_req(sample_tables),
        histograms: into_context_req(histogram_tables),
        sample_count: sample_count_total,
        histogram_count: histogram_count_total,
        exemplar_count: exemplar_count_total,
        discarded_exemplars: if store_exemplars {
            0
        } else {
            dropped_exemplars
        },
        exemplars,
        semantic_index,
        memory_guard: Arc::new(budget.guard),
    })
}

/// Stamps the series' inline metadata for the written table's auto-create: an
/// explicit metric type upgrades the table's metadata quality to `declared`,
/// `UNSPECIFIED` series keep the request-level `inferred` stamp, and units are
/// canonicalised from OpenMetrics words to UCUM. Type and unit stamp
/// independently, as OpenMetrics defines them. Help text is not persisted.
///
/// Every non-zero symbol reference is validated up front, independent of what
/// ends up persisted: the spec requires all references to point into the
/// symbol table.
fn record_series_metadata(
    index: &mut SemanticIndexes,
    symbols: &[&str],
    series_metadata: &Metadata,
    prom_ctx: &PromCtx,
    table_name: &str,
) -> Result<()> {
    // Symbol 0 is the mandatory empty string: no help / no unit.
    if series_metadata.help_ref != 0 {
        symbol_ref(symbols, series_metadata.help_ref, "metadata help")?;
    }
    let unit = if series_metadata.unit_ref != 0 {
        Some(symbol_ref(
            symbols,
            series_metadata.unit_ref,
            "metadata unit",
        )?)
    } else {
        None
    };
    let metric_type = metric_type_value(series_metadata.r#type);
    let ucum = unit.and_then(|unit| openmetrics_unit_to_ucum(unit.trim()));
    if metric_type.is_none() && ucum.is_none() {
        return Ok(());
    }

    let index = index.index_for(prom_ctx.schema.as_deref());
    if let Some(metric_type) = metric_type {
        index.record_scalar(table_name, SEMANTIC_METRIC_TYPE, metric_type);
        index.record_scalar(
            table_name,
            SEMANTIC_METRIC_METADATA_QUALITY,
            METADATA_QUALITY_DECLARED,
        );
    }
    if let Some(ucum) = ucum {
        index.record_scalar(table_name, SEMANTIC_METRIC_UNIT, ucum);
    }
    Ok(())
}

/// The `greptime.semantic.metric.type` value for a wire metric type; `None`
/// for `UNSPECIFIED` (nothing was declared) and out-of-range values.
fn metric_type_value(wire_type: i32) -> Option<&'static str> {
    match metadata::MetricType::try_from(wire_type).ok()? {
        metadata::MetricType::Unspecified => None,
        metadata::MetricType::Counter => Some(METRIC_TYPE_COUNTER),
        metadata::MetricType::Gauge => Some(METRIC_TYPE_GAUGE),
        metadata::MetricType::Histogram => Some(METRIC_TYPE_HISTOGRAM),
        metadata::MetricType::Gaugehistogram => Some(METRIC_TYPE_GAUGE_HISTOGRAM),
        metadata::MetricType::Summary => Some(METRIC_TYPE_SUMMARY),
        metadata::MetricType::Info => Some(METRIC_TYPE_INFO),
        metadata::MetricType::Stateset => Some(METRIC_TYPE_STATESET),
    }
}

#[derive(Default)]
struct SeriesCounts {
    exemplars: usize,
    samples: usize,
    histograms: usize,
    histogram_bytes: usize,
}

fn scan_series(
    mut buf: &[u8],
    labels_refs: &mut Vec<u32>,
    metadata: &mut Metadata,
) -> std::result::Result<SeriesCounts, DecodeError> {
    labels_refs.clear();
    metadata.clear();
    let mut counts = SeriesCounts::default();

    while buf.has_remaining() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match tag {
            TIME_SERIES_LABELS_REFS_TAG => {
                uint32::merge_repeated(wire_type, labels_refs, &mut buf, DecodeContext::default())
                    .map_err(|mut error| {
                    error.push("TimeSeries", "labels_refs");
                    error
                })?
            }
            TIME_SERIES_SAMPLES_TAG => {
                take_length_delimited(wire_type, &mut buf).map_err(|mut error| {
                    error.push("TimeSeries", "samples");
                    error
                })?;
                counts.samples = counts.samples.checked_add(1).ok_or_else(|| {
                    DecodeError::new("remote write v2 sample count overflows usize")
                })?;
            }
            TIME_SERIES_HISTOGRAMS_TAG => {
                let histogram =
                    take_length_delimited(wire_type, &mut buf).map_err(|mut error| {
                        error.push("TimeSeries", "histograms");
                        error
                    })?;
                counts.histograms = counts.histograms.checked_add(1).ok_or_else(|| {
                    DecodeError::new("remote write v2 histogram count overflows usize")
                })?;
                counts.histogram_bytes = counts
                    .histogram_bytes
                    .checked_add(histogram.len())
                    .ok_or_else(|| {
                        DecodeError::new("remote write v2 histogram byte count overflows usize")
                    })?;
            }
            TIME_SERIES_EXEMPLARS_TAG => {
                take_length_delimited(wire_type, &mut buf)?;
                counts.exemplars = counts
                    .exemplars
                    .checked_add(1)
                    .ok_or_else(|| DecodeError::new("exemplar count overflow"))?;
            }
            TIME_SERIES_METADATA_TAG => {
                message::merge(wire_type, metadata, &mut buf, DecodeContext::default()).map_err(
                    |mut error| {
                        error.push("TimeSeries", "metadata");
                        error
                    },
                )?
            }
            _ => skip_field(wire_type, tag, &mut buf, DecodeContext::default())?,
        }
    }

    Ok(counts)
}

#[derive(Default)]
struct LeafScratch {
    sample: Sample,
    histogram: Histogram,
    exemplar: Exemplar,
    exemplars: Vec<Exemplar>,
}

enum SeriesWriter<'a> {
    Samples(&'a mut TableData),
    Histograms(&'a mut TableData),
}

fn decode_series_leaves(
    mut buf: &[u8],
    mut writer: Option<SeriesWriter<'_>>,
    mut tags: PromTags<'_>,
    mut rows_remaining: usize,
    store_exemplars: bool,
    scratch: &mut LeafScratch,
) -> Result<()> {
    let mut sample_row_template = None;
    let mut histogram_row_template = None;
    scratch.exemplars.clear();

    while buf.has_remaining() {
        let (tag, wire_type) = decode_key(&mut buf).context(error::DecodePromRemoteRequestSnafu)?;
        match tag {
            TIME_SERIES_LABELS_REFS_TAG => {
                skip_field(wire_type, tag, &mut buf, DecodeContext::default())
                    .context(error::DecodePromRemoteRequestSnafu)?
            }
            TIME_SERIES_SAMPLES_TAG => {
                scratch.sample.clear();
                message::merge(
                    wire_type,
                    &mut scratch.sample,
                    &mut buf,
                    DecodeContext::default(),
                )
                .map_err(|mut error| {
                    error.push("TimeSeries", "samples");
                    error
                })
                .context(error::DecodePromRemoteRequestSnafu)?;
                rows_remaining = rows_remaining.checked_sub(1).with_context(|| {
                    error::InvalidPromRemoteRequestSnafu {
                        msg: "remote write v2 sample count changed between scans".to_string(),
                    }
                })?;
                if let Some(SeriesWriter::Samples(table_data)) = &mut writer {
                    if sample_row_template.is_none() {
                        let timestamp_index = table_data.ensure_column_by_name(
                            greptime_timestamp(),
                            ColumnDataType::TimestampMillisecond,
                            SemanticType::Timestamp,
                        )?;
                        let value_index = table_data.ensure_column_by_name(
                            greptime_value(),
                            ColumnDataType::Float64,
                            SemanticType::Field,
                        )?;
                        let mut row = table_data.alloc_one_row();
                        row_writer::write_tags(
                            table_data,
                            std::mem::take(&mut tags).into_iter(),
                            &mut row,
                        )?;
                        sample_row_template = Some((row, timestamp_index, value_index));
                    }

                    if let Some((row, timestamp_index, value_index)) = sample_row_template.as_mut()
                    {
                        row[*timestamp_index].value_data = Some(
                            ValueData::TimestampMillisecondValue(scratch.sample.timestamp),
                        );
                        row[*value_index].value_data =
                            Some(ValueData::F64Value(scratch.sample.value));
                        let row = if rows_remaining == 0 {
                            std::mem::take(row)
                        } else {
                            row.clone()
                        };
                        table_data.add_row(row);
                    }
                }
            }
            TIME_SERIES_HISTOGRAMS_TAG => {
                scratch.histogram.clear();
                message::merge(
                    wire_type,
                    &mut scratch.histogram,
                    &mut buf,
                    DecodeContext::default(),
                )
                .map_err(|mut error| {
                    error.push("TimeSeries", "histograms");
                    error
                })
                .context(error::DecodePromRemoteRequestSnafu)?;
                rows_remaining = rows_remaining.checked_sub(1).with_context(|| {
                    error::InvalidPromRemoteRequestSnafu {
                        msg: "remote write v2 histogram count changed between scans".to_string(),
                    }
                })?;
                if let Some(SeriesWriter::Histograms(table_data)) = &mut writer {
                    // Validate every payload, including subsequent histograms in a series.
                    let value = encode_native_histogram(&scratch.histogram).map_err(|error| {
                        error::InvalidPromRemoteRequestSnafu {
                            msg: format!("remote write v2 {error}"),
                        }
                        .build()
                    })?;
                    if histogram_row_template.is_none() {
                        let timestamp_index = table_data.ensure_column_by_name(
                            greptime_timestamp(),
                            ColumnDataType::TimestampMillisecond,
                            SemanticType::Timestamp,
                        )?;
                        let value_index = match table_data.column_index(greptime_native_histogram())
                        {
                            Some(index) => index,
                            None => {
                                let schema = native_histogram_column_schema().map_err(|error| {
                                    error::InvalidPromRemoteRequestSnafu {
                                        msg: format!("remote write v2 {error}"),
                                    }
                                    .build()
                                })?;
                                table_data.ensure_column(schema)?
                            }
                        };
                        let mut row = table_data.alloc_one_row();
                        row_writer::write_tags(
                            table_data,
                            std::mem::take(&mut tags).into_iter(),
                            &mut row,
                        )?;
                        histogram_row_template = Some((row, timestamp_index, value_index));
                    }
                    if let Some((template, timestamp_index, value_index)) =
                        histogram_row_template.as_mut()
                    {
                        // Clone only tags, never the previous histogram's bucket lists.
                        let mut row = if rows_remaining == 0 {
                            std::mem::take(template)
                        } else {
                            template.clone()
                        };
                        row[*timestamp_index].value_data = Some(
                            ValueData::TimestampMillisecondValue(scratch.histogram.timestamp),
                        );
                        row[*value_index].value_data = Some(value);
                        table_data.add_row(row);
                    }
                }
            }
            TIME_SERIES_EXEMPLARS_TAG if !store_exemplars => {
                take_length_delimited(wire_type, &mut buf)
                    .map_err(|mut error| {
                        error.push("TimeSeries", "exemplars");
                        error
                    })
                    .context(error::DecodePromRemoteRequestSnafu)?;
            }
            TIME_SERIES_EXEMPLARS_TAG => {
                scratch.exemplar.clear();
                message::merge(
                    wire_type,
                    &mut scratch.exemplar,
                    &mut buf,
                    DecodeContext::default(),
                )
                .map_err(|mut error| {
                    error.push("TimeSeries", "exemplars");
                    error
                })
                .context(error::DecodePromRemoteRequestSnafu)?;
                scratch
                    .exemplars
                    .push(std::mem::take(&mut scratch.exemplar));
            }
            TIME_SERIES_METADATA_TAG => {
                take_length_delimited(wire_type, &mut buf)
                    .map_err(|mut error| {
                        error.push("TimeSeries", "metadata");
                        error
                    })
                    .context(error::DecodePromRemoteRequestSnafu)?;
            }
            _ => skip_field(wire_type, tag, &mut buf, DecodeContext::default())
                .context(error::DecodePromRemoteRequestSnafu)?,
        }
    }

    ensure!(
        rows_remaining == 0,
        error::InvalidPromRemoteRequestSnafu {
            msg: "remote write v2 row count changed between scans".to_string(),
        }
    );

    Ok(())
}

fn take_length_delimited<'a>(
    wire_type: WireType,
    buf: &mut &'a [u8],
) -> std::result::Result<&'a [u8], DecodeError> {
    if wire_type != WireType::LengthDelimited {
        return Err(DecodeError::new(format!(
            "invalid wire type: {wire_type:?} (expected LengthDelimited)"
        )));
    }

    let len = decode_varint(buf)?;
    let len =
        usize::try_from(len).map_err(|_| DecodeError::new("length delimiter exceeds usize"))?;
    if len > buf.len() {
        return Err(DecodeError::new("buffer underflow"));
    }
    let (value, remaining) = buf.split_at(len);
    *buf = remaining;
    Ok(value)
}

fn checked_total(total: u64, count: usize, name: &str) -> Result<u64> {
    let count =
        u64::try_from(count)
            .ok()
            .with_context(|| error::InvalidPromRemoteRequestSnafu {
                msg: format!("remote write v2 {name} count exceeds u64"),
            })?;
    total
        .checked_add(count)
        .with_context(|| error::InvalidPromRemoteRequestSnafu {
            msg: format!("remote write v2 {name} count overflows u64"),
        })
}

fn get_or_create_table_data(
    tables: &mut HashMap<PromCtx, HashMap<String, TableData>>,
    prom_ctx: PromCtx,
    table_name: String,
    column_count: usize,
    row_count: usize,
) -> &mut TableData {
    match tables.entry(prom_ctx).or_default().entry(table_name) {
        Entry::Occupied(entry) => {
            let table_data = entry.into_mut();
            table_data.reserve_rows(row_count);
            table_data
        }
        Entry::Vacant(entry) => entry.insert(TableData::new(column_count, row_count)),
    }
}

fn ensure_no_reserved_labels(tags: &PromTags<'_>, has_samples: bool) -> Result<()> {
    for (name, _) in tags {
        ensure!(
            *name != greptime_timestamp() && (!has_samples || *name != greptime_value()),
            error::InvalidPromRemoteRequestSnafu {
                msg: format!("remote write v2 label `{name}` conflicts with a reserved column"),
            }
        );
    }

    Ok(())
}

fn ensure_no_internal_histogram_labels(tags: &PromTags<'_>) -> Result<()> {
    // The histogram field column is generated from the protobuf payload.
    for (name, _) in tags {
        ensure!(
            *name != greptime_native_histogram() && *name != NATIVE_HISTOGRAM_FIELD,
            error::InvalidPromRemoteRequestSnafu {
                msg: format!(
                    "remote write v2 label `{name}` conflicts with an internal native histogram label"
                ),
            }
        );
    }

    Ok(())
}

fn resolve_series_labels<'a>(
    symbols: &'a [&str],
    labels_refs: &[u32],
    label_names: &mut HashSet<&'a str>,
) -> Result<ResolvedSeriesLabels<'a>> {
    ensure!(
        labels_refs.len().is_multiple_of(2),
        error::InvalidPromRemoteRequestSnafu {
            msg: "remote write v2 labels_refs must contain name/value pairs".to_string(),
        }
    );

    let mut prom_ctx = PromCtx::default();
    let mut table_name = None;
    let mut tags = Vec::with_capacity(labels_refs.len() / 2);
    label_names.clear();

    for pair in labels_refs.as_chunks::<2>().0 {
        let name = symbol_ref(symbols, pair[0], "label name")?;
        let value = symbol_ref(symbols, pair[1], "label value")?;
        validate_label(name)?;
        ensure!(
            label_names.insert(name),
            error::InvalidPromRemoteRequestSnafu {
                msg: format!("remote write v2 label name `{name}` is repeated"),
            }
        );

        if name == METRIC_NAME_LABEL {
            table_name = Some(value.to_string());
            continue;
        }
        if apply_remote_write_special_label(name, value, &mut prom_ctx) {
            continue;
        }

        tags.push((name, value.to_string()));
    }

    let table_name = table_name.with_context(|| error::InvalidPromRemoteRequestSnafu {
        msg: "missing '__name__' label in time-series".to_string(),
    })?;
    ensure!(
        !table_name.is_empty(),
        error::InvalidPromRemoteRequestSnafu {
            msg: "remote write v2 label `__name__` value must not be empty".to_string(),
        }
    );

    Ok((prom_ctx, table_name, tags))
}

fn validate_label(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty(),
        error::InvalidPromRemoteRequestSnafu {
            msg: format!("remote write v2 invalid label name `{name}`"),
        }
    );

    Ok(())
}

fn symbol_ref<'a>(symbols: &'a [&str], idx: u32, field: &str) -> Result<&'a str> {
    let idx = usize::try_from(idx)
        .ok()
        .with_context(|| error::InvalidPromRemoteRequestSnafu {
            msg: format!("remote write v2 {field} symbol reference exceeds usize"),
        })?;
    symbols
        .get(idx)
        .copied()
        .with_context(|| error::InvalidPromRemoteRequestSnafu {
            msg: format!(
                "remote write v2 {field} symbol reference {idx} is out of range, symbols len: {}",
                symbols.len()
            ),
        })
}

#[allow(deprecated)]
fn apply_remote_write_special_label(name: &str, value: &str, prom_ctx: &mut PromCtx) -> bool {
    match name {
        SCHEMA_LABEL => {
            prom_ctx.schema = Some(value.to_string());
            true
        }
        DATABASE_LABEL | DATABASE_LABEL_ALT => {
            if prom_ctx.schema.is_none() {
                prom_ctx.schema = Some(value.to_string());
            }
            true
        }
        PHYSICAL_TABLE_LABEL | PHYSICAL_TABLE_LABEL_ALT => {
            prom_ctx.physical_table = Some(value.to_string());
            true
        }
        _ => false,
    }
}

fn into_context_req(tables: HashMap<PromCtx, HashMap<String, TableData>>) -> ContextReq {
    let mut ctx_req = ContextReq::default();
    for (prom_ctx, tables) in tables {
        ctx_req.add_rows(
            ContextOpt::from(prom_ctx),
            tables.into_iter().map(|(table_name, table_data)| {
                table_data_to_row_insert_request(table_name, table_data)
            }),
        );
    }
    ctx_req
}

fn table_data_to_row_insert_request(table_name: String, table_data: TableData) -> RowInsertRequest {
    RowInsertRequest {
        table_name,
        rows: Some(table_data.into_rows()),
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod test_util {
    use api::greptime_proto::io::prometheus::write::v2::{Histogram, Request, Sample, TimeSeries};
    use api::v1::RowInsertRequest;
    use bytes::Bytes;
    use prost::Message;
    use snafu::ResultExt;

    use crate::error::{self, Result};
    use crate::prom_remote_write::decompress_remote_write_body;
    use crate::prom_store::snappy_compress;
    use crate::request_memory_limiter::ServerMemoryLimiter;

    pub fn request_with_labels_and_samples(
        labels: Vec<(&str, &str)>,
        samples: Vec<Sample>,
    ) -> Request {
        request_with_labels(labels, samples, Vec::new())
    }

    pub fn request_with_labels_and_histograms(
        labels: Vec<(&str, &str)>,
        histograms: Vec<Histogram>,
    ) -> Request {
        request_with_labels(labels, Vec::new(), histograms)
    }

    pub fn decode_request(is_zstd: bool, body: Bytes) -> Result<Request> {
        let buf = block_on_decode(is_zstd, body)?;
        Request::decode(&buf[..]).context(error::DecodePromRemoteRequestSnafu)
    }

    /// Runs the charged decompression on a throwaway runtime so plain `#[test]`
    /// callers can stay synchronous.
    fn block_on_decode(is_zstd: bool, body: Bytes) -> Result<Vec<u8>> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                decompress_remote_write_body(is_zstd, &body[..], &ServerMemoryLimiter::default(), 0)
                    .await
                    .map(|buf| buf.to_vec())
            })
    }

    pub fn write_requests(
        request: Request,
    ) -> Result<(Vec<RowInsertRequest>, Vec<RowInsertRequest>, u64, u64)> {
        let body = Bytes::from(snappy_compress(&request.encode_to_vec())?);
        decode_write_requests(false, body)
    }

    pub fn decode_write_requests(
        is_zstd: bool,
        body: Bytes,
    ) -> Result<(Vec<RowInsertRequest>, Vec<RowInsertRequest>, u64, u64)> {
        let requests = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(super::decode_remote_write_v2(
                is_zstd,
                body,
                false,
                &ServerMemoryLimiter::default(),
                0,
            ))?;
        Ok((
            requests.samples.all_req().collect(),
            requests.histograms.all_req().collect(),
            requests.sample_count,
            requests.histogram_count,
        ))
    }

    pub fn decode_uncompressed_write_requests(
        body: &[u8],
    ) -> Result<(Vec<RowInsertRequest>, Vec<RowInsertRequest>, u64, u64)> {
        let limiter = ServerMemoryLimiter::default();
        let mut scratch = super::ConversionBudget::new(&limiter, 0)?;
        scratch.reserve(Some(
            super::conversion_scratch_bytes(body, false)
                .context(error::DecodePromRemoteRequestSnafu)?,
        ))?;
        let budget = super::ConversionBudget::new(&limiter, scratch.guard.granted_bytes())?;
        let request =
            super::BorrowedRequest::decode(body).context(error::DecodePromRemoteRequestSnafu)?;
        let requests = super::convert_remote_write_v2(request, false, budget)?;
        Ok((
            requests.samples.all_req().collect(),
            requests.histograms.all_req().collect(),
            requests.sample_count,
            requests.histogram_count,
        ))
    }

    pub fn histogram(timestamp: i64) -> Histogram {
        Histogram {
            timestamp,
            ..Default::default()
        }
    }

    fn request_with_labels(
        labels: Vec<(&str, &str)>,
        samples: Vec<Sample>,
        histograms: Vec<Histogram>,
    ) -> Request {
        let mut symbols = vec!["".to_string()];
        let mut labels_refs = Vec::with_capacity(labels.len() * 2);
        for (name, value) in labels {
            labels_refs.push(push_symbol(&mut symbols, name));
            labels_refs.push(push_symbol(&mut symbols, value));
        }

        Request {
            symbols,
            timeseries: vec![TimeSeries {
                labels_refs,
                samples,
                histograms,
                exemplars: Vec::new(),
                metadata: None,
            }],
        }
    }

    fn push_symbol(symbols: &mut Vec<String>, symbol: &str) -> u32 {
        if let Some(idx) = symbols.iter().position(|s| s == symbol) {
            return idx as u32;
        }

        let idx = symbols.len();
        symbols.push(symbol.to_string());
        idx as u32
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::Rows;
    use api::v1::value::ValueData;
    use common_query::prelude::{greptime_timestamp, greptime_value, set_default_prefix};
    use session::context::QueryContext;

    use super::*;
    use crate::error;
    use crate::http::prom_store::PHYSICAL_TABLE_PARAM;
    use crate::prom_store::{DATABASE_LABEL, PHYSICAL_TABLE_LABEL};

    #[test]
    fn test_decode_remote_write_v2_request() {
        let request = Request {
            symbols: vec![
                "".to_string(),
                "__name__".to_string(),
                "http_requests_total".to_string(),
            ],
            timeseries: vec![TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![Sample {
                    value: 42.0,
                    timestamp: 1000,
                    start_timestamp: 0,
                }],
                histograms: Vec::new(),
                exemplars: Vec::new(),
                metadata: Some(Metadata {
                    r#type: metadata::MetricType::Counter as i32,
                    help_ref: 0,
                    unit_ref: 0,
                }),
            }],
        };
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());

        let decoded = test_util::decode_request(false, body.clone()).unwrap();

        assert_eq!(decoded.symbols, request.symbols);
        assert_eq!(decoded.timeseries.len(), 1);
        assert_eq!(decoded.timeseries[0].labels_refs, vec![1, 2]);
        assert_eq!(decoded.timeseries[0].samples.len(), 1);
        assert_eq!(decoded.timeseries[0].samples[0].value, 42.0);
        assert_eq!(decoded.timeseries[0].metadata.as_ref().unwrap().r#type, 1);
        assert_eq!(
            decode_v2_on_test_runtime(true, body).unwrap().sample_count,
            1
        );
    }

    #[test]
    fn test_fused_decoder_accepts_arbitrary_field_order_and_split_labels() {
        let mut first_sample = Sample {
            value: 42.0,
            timestamp: 1000,
            start_timestamp: 500,
        }
        .encode_to_vec();
        first_sample.extend(varint_field(90, 1));
        let second_sample = Sample {
            value: 43.0,
            timestamp: 2000,
            start_timestamp: 1000,
        }
        .encode_to_vec();

        let mut series = encoded_message_field(2, &first_sample);
        series.extend(packed_u32_field(1, &[1]));
        series.extend(varint_field(90, 1));
        series.extend(encoded_message_field(2, &second_sample));
        series.extend(varint_field(1, 2));

        let mut wire = encoded_message_field(5, &series);
        wire.extend(string_field(4, b""));
        wire.extend(varint_field(90, 1));
        wire.extend(string_field(4, METRIC_NAME_LABEL.as_bytes()));
        wire.extend(encoded_message_field(5, &packed_u32_field(1, &[99])));
        wire.extend(string_field(4, b"http_requests_total"));

        let requests = decode_wire(&wire).unwrap();
        assert_eq!(requests.sample_count, 2);
        assert_eq!(requests.histogram_count, 0);
        let rows = requests.samples.all_req().next().unwrap().rows.unwrap();
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(
            rows.schema
                .iter()
                .map(|column| column.column_name.as_str())
                .collect::<Vec<_>>(),
            vec![greptime_timestamp(), greptime_value()]
        );
        assert_eq!(
            rows.rows[0].values[1].value_data,
            Some(ValueData::F64Value(42.0))
        );
        assert_eq!(
            rows.rows[1].values[1].value_data,
            Some(ValueData::F64Value(43.0))
        );
    }

    #[test]
    fn test_fused_decoder_accepts_histogram_before_labels_and_unknown_fields() {
        let mut histogram = Histogram {
            count: Some(Count::CountInt(0)),
            zero_count: Some(ZeroCount::ZeroCountInt(0)),
            timestamp: 2000,
            start_timestamp: 1000,
            ..Default::default()
        }
        .encode_to_vec();
        histogram.extend(varint_field(90, 1));

        let mut series = encoded_message_field(3, &histogram);
        series.extend(packed_u32_field(1, &[1, 2]));
        let wire = request_wire(&["", METRIC_NAME_LABEL, "metric"], &[series]);

        let requests = decode_wire(&wire).unwrap();
        assert_eq!(requests.histogram_count, 1);
        let rows = requests.histograms.all_req().next().unwrap().rows.unwrap();
        assert_eq!(
            histogram_field_value(&rows, 0, START_TIMESTAMP_FIELD),
            Some(ValueData::TimestampMillisecondValue(1000))
        );
    }

    #[test]
    fn test_fused_decoder_rejects_malformed_wire() {
        let mut wrong_request_wire = varint_field(4, 0);
        let invalid_utf8 = string_field(4, &[0xff]);

        let mut truncated_request = Vec::new();
        prost::encoding::encode_key(5, WireType::LengthDelimited, &mut truncated_request);
        prost::encoding::encode_varint(2, &mut truncated_request);
        truncated_request.push(0);

        let mut oversized_request = Vec::new();
        prost::encoding::encode_key(4, WireType::LengthDelimited, &mut oversized_request);
        prost::encoding::encode_varint(u64::MAX, &mut oversized_request);

        let malformed_varint = vec![0x80; 10];

        let mut wrong_labels_wire = Vec::new();
        prost::encoding::encode_key(1, WireType::SixtyFourBit, &mut wrong_labels_wire);
        wrong_labels_wire.extend([0; 8]);
        wrong_labels_wire = request_wire(&[""], &[std::mem::take(&mut wrong_labels_wire)]);

        let wrong_series_wire = request_wire(&[""], &[varint_field(2, 0)]);

        let mut truncated_series = Vec::new();
        prost::encoding::encode_key(2, WireType::LengthDelimited, &mut truncated_series);
        prost::encoding::encode_varint(2, &mut truncated_series);
        truncated_series.push(0x08);
        let truncated_series = request_wire(&[""], &[truncated_series]);

        let mut oversized_series = Vec::new();
        prost::encoding::encode_key(3, WireType::LengthDelimited, &mut oversized_series);
        prost::encoding::encode_varint(u64::MAX, &mut oversized_series);
        let oversized_series = request_wire(&[""], &[oversized_series]);

        let invalid_sample = series_wire(&[1, 2], 2, &varint_field(1, 1));
        let invalid_sample = request_wire(&["", METRIC_NAME_LABEL, "metric"], &[invalid_sample]);
        let invalid_histogram = series_wire(&[1, 2], 3, &varint_field(3, 1));
        let invalid_histogram =
            request_wire(&["", METRIC_NAME_LABEL, "metric"], &[invalid_histogram]);

        for (name, wire) in [
            (
                "wrong request wire type",
                std::mem::take(&mut wrong_request_wire),
            ),
            ("invalid utf8", invalid_utf8),
            ("truncated request", truncated_request),
            ("oversized request length", oversized_request),
            ("malformed varint", malformed_varint),
            ("wrong labels wire type", wrong_labels_wire),
            ("wrong series wire type", wrong_series_wire),
            ("truncated series", truncated_series),
            ("oversized series length", oversized_series),
            ("invalid sample", invalid_sample),
            ("invalid histogram", invalid_histogram),
        ] {
            let error = decode_wire_error(&wire, name);
            assert!(
                matches!(error, error::Error::DecodePromRemoteRequest { .. }),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn test_fused_decoder_rejects_malformed_ignored_messages() {
        for tag in [
            TIME_SERIES_SAMPLES_TAG,
            TIME_SERIES_HISTOGRAMS_TAG,
            TIME_SERIES_METADATA_TAG,
        ] {
            let series = series_wire(&[1, 2], tag, &[0x08]);
            let wire = request_wire(&["", METRIC_NAME_LABEL, "metric"], &[series]);
            for store_exemplars in [false, true] {
                assert!(matches!(
                    decode_wire_with_exemplars(&wire, store_exemplars),
                    Err(error::Error::DecodePromRemoteRequest { .. })
                ));
            }
        }

        for with_sample in [false, true] {
            let mut series = series_wire(&[1, 2], TIME_SERIES_EXEMPLARS_TAG, &[0x08]);
            if with_sample {
                series.extend(encoded_message_field(TIME_SERIES_SAMPLES_TAG, &[]));
            }
            let wire = request_wire(&["", METRIC_NAME_LABEL, "metric"], &[series]);
            assert!(matches!(
                decode_wire(&wire),
                Err(error::Error::DecodePromRemoteRequest { .. })
            ));
            let decoded = decode_wire_with_exemplars(&wire, false).unwrap();
            assert_eq!(decoded.sample_count, u64::from(with_sample));
            assert_eq!(decoded.discarded_exemplars, 1);
        }
    }

    #[test]
    fn test_fused_decoder_rejects_invalid_exemplar_symbol_refs() {
        if crate::metrics::isolate_process_global_counter_test(
            module_path!(),
            "test_fused_decoder_rejects_invalid_exemplar_symbol_refs",
        ) {
            return;
        }
        let request = Request {
            symbols: vec![
                String::new(),
                METRIC_NAME_LABEL.to_string(),
                "metric".to_string(),
            ],
            timeseries: vec![TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![Sample::default()],
                exemplars: vec![Exemplar {
                    labels_refs: vec![99],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        assert!(decode_test_request(request).is_err());

        // Even-length out-of-range exemplar label references exercise symbol lookup:
        // rejected when storage is enabled, skipped and counted when storage is disabled.
        let out_of_range_pair = Request {
            symbols: vec![
                String::new(),
                METRIC_NAME_LABEL.to_string(),
                "metric".to_string(),
            ],
            timeseries: vec![TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![Sample::default()],
                exemplars: vec![Exemplar {
                    labels_refs: vec![1, 99],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        assert!(decode_test_request_with_exemplars(out_of_range_pair.clone(), true).is_err());

        let dropped = crate::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["prometheus_v2"]);
        let before = dropped.get();
        let decoded = decode_test_request_with_exemplars(out_of_range_pair, false).unwrap();
        assert_eq!(decoded.sample_count, 1);
        assert_eq!(decoded.exemplar_count, 0);
        assert!(decoded.exemplars.is_empty());
        assert_eq!(dropped.get() - before, 1);
    }

    #[test]
    fn test_invalid_exemplars_preserve_samples_and_counts() {
        let valid = Exemplar {
            labels_refs: vec![3, 4],
            timestamp: 1,
            value: 0.5,
        };
        for invalid in [
            Exemplar {
                labels_refs: vec![3, 4, 3, 4],
                ..valid.clone()
            },
            Exemplar {
                labels_refs: vec![3, 5],
                ..valid.clone()
            },
            Exemplar {
                timestamp: i64::MAX,
                ..valid.clone()
            },
            Exemplar {
                labels_refs: vec![6, 4],
                ..valid.clone()
            },
        ] {
            for retain_valid in [false, true] {
                let mut observations = vec![invalid.clone()];
                if retain_valid {
                    observations.extend([valid.clone(), invalid.clone(), valid.clone()]);
                }
                let request = Request {
                    symbols: vec![
                        "".into(),
                        METRIC_NAME_LABEL.into(),
                        "metric".into(),
                        "trace_id".into(),
                        "abc".into(),
                        "x".repeat(128),
                        datatypes::json::JSON2_REMAINDER_FIELD_NAME.into(),
                    ],
                    timeseries: vec![TimeSeries {
                        labels_refs: vec![1, 2],
                        samples: vec![Sample::default()],
                        exemplars: observations,
                        ..Default::default()
                    }],
                };
                let converted = decode_test_request(request).unwrap();
                assert_eq!(converted.sample_count, 1);
                let expected = if retain_valid { 2 } else { 0 };
                assert_eq!(converted.exemplar_count, expected);
                assert_eq!(converted.discarded_exemplars, 0);
                assert_eq!(
                    converted.exemplars.values().map(Vec::len).sum::<usize>(),
                    expected as usize
                );
            }
        }
    }

    #[test]
    fn test_fused_decoder_preserves_empty_request_and_series_behavior() {
        let request = Request {
            symbols: vec![
                String::new(),
                METRIC_NAME_LABEL.to_string(),
                "metric".to_string(),
                "job".to_string(),
            ],
            timeseries: vec![
                TimeSeries {
                    labels_refs: vec![99, 99],
                    ..Default::default()
                },
                TimeSeries {
                    labels_refs: vec![1],
                    ..Default::default()
                },
                TimeSeries {
                    labels_refs: vec![3, 2, 3, 2],
                    ..Default::default()
                },
                TimeSeries::default(),
            ],
        };

        let requests = decode_test_request(request).unwrap();
        assert_eq!(requests.sample_count, 0);
        assert_eq!(requests.histogram_count, 0);

        let requests = decode_test_request(Request {
            symbols: vec![String::new()],
            timeseries: Vec::new(),
        })
        .unwrap();
        assert_eq!(requests.sample_count, 0);
        assert!(decode_wire(&[]).is_err());
        assert!(decode_wire(&[0x0a, 0x00]).is_err());
    }

    #[test]
    fn test_fused_decoder_rejects_duplicate_resolved_label_names() {
        let request = Request {
            symbols: vec![
                String::new(),
                METRIC_NAME_LABEL.to_string(),
                "metric".to_string(),
                "job".to_string(),
                "job".to_string(),
                "api".to_string(),
                "worker".to_string(),
            ],
            timeseries: vec![TimeSeries {
                labels_refs: vec![1, 2, 3, 5, 4, 6],
                samples: vec![Sample::default()],
                ..Default::default()
            }],
        };

        assert_invalid(
            "duplicate resolved labels",
            request,
            "label name `job` is repeated",
        );
    }

    #[test]
    fn test_fused_decoder_rejects_malformed_series_with_histograms() {
        let histogram = series_wire(
            &[1, 2],
            3,
            &Histogram {
                count: Some(Count::CountInt(0)),
                zero_count: Some(ZeroCount::ZeroCountInt(0)),
                ..Default::default()
            }
            .encode_to_vec(),
        );
        let malformed_sample = series_wire(&[1, 3], 2, &[0x08]);

        let wire = request_wire(
            &["", METRIC_NAME_LABEL, "histogram", "sample"],
            &[histogram.clone(), malformed_sample.clone()],
        );
        let error = decode_wire_error(&wire, "histogram before malformed series");
        assert!(matches!(
            error,
            error::Error::DecodePromRemoteRequest { .. }
        ));

        let wire = request_wire(
            &["", METRIC_NAME_LABEL, "histogram", "sample"],
            &[malformed_sample, histogram.clone()],
        );
        let error = decode_wire_error(&wire, "malformed series before histogram");
        assert!(matches!(
            error,
            error::Error::DecodePromRemoteRequest { .. }
        ));

        let missing_name = series_wire(&[3, 4], 2, &Sample::default().encode_to_vec());
        let wire = request_wire(
            &["", METRIC_NAME_LABEL, "metric", "job", "api"],
            &[missing_name, histogram],
        );
        let error = decode_wire_error(&wire, "conversion error before histogram");
        assert!(error.to_string().contains("missing '__name__'"));
    }

    #[test]
    fn test_into_context_req_samples() {
        let ctx_req = decode_test_request(test_util::request_with_labels_and_samples(
            vec![
                (METRIC_NAME_LABEL, "http_requests_total"),
                ("job", "api"),
                ("instance", "localhost:9090"),
            ],
            vec![
                Sample {
                    value: 42.0,
                    timestamp: 1000,
                    start_timestamp: 0,
                },
                Sample {
                    value: 43.0,
                    timestamp: 2000,
                    start_timestamp: 0,
                },
            ],
        ))
        .unwrap();

        assert_eq!(ctx_req.sample_count, 2);
        assert_eq!(ctx_req.histogram_count, 0);
        assert_eq!(ctx_req.histograms.all_req().count(), 0);
        let mut inserts = ctx_req.samples.all_req().collect::<Vec<_>>();
        assert_eq!(inserts.len(), 1);

        let request = inserts.pop().unwrap();
        assert_eq!(request.table_name, "http_requests_total");
        let rows = request.rows.unwrap();
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(
            rows.schema
                .iter()
                .map(|col| col.column_name.as_str())
                .collect::<Vec<_>>(),
            vec![greptime_timestamp(), greptime_value(), "job", "instance"]
        );
        assert_eq!(
            rows.rows[0].values[0].value_data,
            Some(ValueData::TimestampMillisecondValue(1000))
        );
        assert_eq!(
            rows.rows[0].values[1].value_data,
            Some(ValueData::F64Value(42.0))
        );
        assert_eq!(
            rows.rows[0].values[2].value_data,
            Some(ValueData::StringValue("api".to_string()))
        );
        assert_eq!(
            rows.rows[0].values[3].value_data,
            Some(ValueData::StringValue("localhost:9090".to_string()))
        );
        assert_eq!(
            rows.rows[1].values[0].value_data,
            Some(ValueData::TimestampMillisecondValue(2000))
        );
        assert_eq!(
            rows.rows[1].values[1].value_data,
            Some(ValueData::F64Value(43.0))
        );
        assert_eq!(
            rows.rows[1].values[2].value_data,
            Some(ValueData::StringValue("api".to_string()))
        );
        assert_eq!(
            rows.rows[1].values[3].value_data,
            Some(ValueData::StringValue("localhost:9090".to_string()))
        );
    }

    #[test]
    fn test_into_context_req_special_labels() {
        let ctx_req = decode_test_request(test_util::request_with_labels_and_samples(
            vec![
                (METRIC_NAME_LABEL, "cpu_usage"),
                (DATABASE_LABEL, "tenant_a"),
                (PHYSICAL_TABLE_LABEL, "metrics_physical"),
                ("job", "api"),
            ],
            vec![Sample {
                value: 1.0,
                timestamp: 1000,
                start_timestamp: 0,
            }],
        ))
        .unwrap();

        let mut iter = ctx_req
            .samples
            .as_req_iter(Arc::new(QueryContext::with("greptime", "public")));
        let (ctx, reqs) = iter.next().unwrap();
        assert!(iter.next().is_none());

        assert_eq!(ctx.current_schema(), "tenant_a");
        assert_eq!(
            ctx.extension(PHYSICAL_TABLE_PARAM),
            Some("metrics_physical")
        );
        assert_eq!(reqs.inserts.len(), 1);

        let rows = reqs.inserts[0].rows.as_ref().unwrap();
        assert_eq!(
            rows.schema
                .iter()
                .map(|col| col.column_name.as_str())
                .collect::<Vec<_>>(),
            vec![greptime_timestamp(), greptime_value(), "job"]
        );
    }

    #[tokio::test]
    async fn test_expanded_rows_are_charged_before_allocation_and_released() {
        use common_memory_manager::OnExhaustedPolicy;
        let label = "x".repeat(64 * 1024);
        let mut request = request_with_sample(vec![(METRIC_NAME_LABEL, "metric"), ("tag", &label)]);
        request.timeseries[0].samples = vec![Sample::default(); 10_000];
        let limiter = ServerMemoryLimiter::new(8 * 1024 * 1024, OnExhaustedPolicy::Fail);
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        let error = match decode_remote_write_v2(false, body, false, &limiter, 0).await {
            Ok(_) => panic!("interned labels must not expand past the quota"),
            Err(error) => error,
        };
        assert!(matches!(error, error::Error::MemoryLimitExceeded { .. }));
        assert_eq!(limiter.used_bytes(), 0);

        request.timeseries[0].samples.truncate(1);
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        let decoded = decode_remote_write_v2(false, body, false, &limiter, 0)
            .await
            .unwrap();
        assert!(limiter.used_bytes() >= label.len() as u64);
        let progress = session::write_progress::WriteProgress::with_reservation(
            decoded.memory_guard.granted_bytes(),
            decoded.memory_guard.clone(),
        );
        drop(decoded);
        assert!(limiter.used_bytes() >= label.len() as u64);
        drop(progress);
        assert_eq!(limiter.used_bytes(), 0);
        let mut budget = ConversionBudget::new(&limiter, 0).unwrap();
        assert!(budget.reserve(usize::MAX.checked_mul(2)).is_err());
    }

    #[tokio::test]
    async fn test_exemplar_conversion_reserves_repeated_labels() {
        if crate::metrics::isolate_process_global_counter_test(
            module_path!(),
            "test_exemplar_conversion_reserves_repeated_labels",
        ) {
            return;
        }
        let limiter = ServerMemoryLimiter::new(128 * 1024, OnExhaustedPolicy::Fail);
        let label = "x".repeat(4096);
        let mut request =
            request_with_sample(vec![(METRIC_NAME_LABEL, "metric"), ("host", &label)]);
        request.timeseries[0].samples.clear();
        request.timeseries[0].exemplars = vec![Exemplar::default(); 128];
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        assert!(matches!(
            decode_remote_write_v2(false, body.clone(), true, &limiter, 0).await,
            Err(error::Error::MemoryLimitExceeded { .. })
        ));
        assert_eq!(limiter.used_bytes(), 0);

        // With exemplar storage disabled, the same payload fits within quota and counts dropped exemplars.
        let dropped = crate::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["prometheus_v2"]);
        let before = dropped.get();
        let skipped = decode_remote_write_v2(false, body, false, &limiter, 0)
            .await
            .unwrap();
        assert_eq!(skipped.exemplar_count, 0);
        assert!(skipped.exemplars.is_empty());
        assert_eq!(dropped.get() - before, 128);
        drop(skipped);
        assert_eq!(limiter.used_bytes(), 0);

        request.timeseries[0].exemplars.truncate(1);
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        let decoded = decode_remote_write_v2(false, body, true, &limiter, 0)
            .await
            .unwrap();
        assert_eq!(decoded.exemplar_count, 1);
        assert!(limiter.used_bytes() >= label.len() as u64);
        let progress = session::write_progress::WriteProgress::with_reservation(
            decoded.memory_guard.granted_bytes(),
            decoded.memory_guard.clone(),
        );
        drop(decoded);
        assert!(limiter.used_bytes() >= label.len() as u64);
        drop(progress);
        assert_eq!(limiter.used_bytes(), 0);
    }

    #[tokio::test]
    async fn test_histogram_with_many_discarded_exemplars_excludes_exemplar_wire_bytes_from_quota()
    {
        if crate::metrics::isolate_process_global_counter_test(
            module_path!(),
            "test_histogram_with_many_discarded_exemplars_excludes_exemplar_wire_bytes_from_quota",
        ) {
            return;
        }
        let label = "x".repeat(512);
        let exemplar_count = 256usize;
        let mut request =
            request_with_sample(vec![(METRIC_NAME_LABEL, "metric"), ("host", &label)]);
        let trace_key = push_test_symbol(&mut request.symbols, "trace_id");
        let trace_val = push_test_symbol(&mut request.symbols, &"a".repeat(32));
        request.timeseries[0].samples.clear();
        request.timeseries[0].histograms = vec![Histogram {
            count: Some(Count::CountInt(1)),
            zero_count: Some(ZeroCount::ZeroCountInt(1)),
            sum: 1.0,
            timestamp: 1000,
            ..Default::default()
        }];
        let scratch_without_exemplars =
            conversion_scratch_bytes(&request.encode_to_vec(), false).unwrap();
        request.timeseries[0].exemplars = (0..exemplar_count)
            .map(|i| Exemplar {
                labels_refs: vec![trace_key, trace_val],
                value: i as f64,
                timestamp: 1000 + i as i64,
            })
            .collect();

        let wire = request.encode_to_vec();
        let borrowed = BorrowedRequest::decode(&wire).unwrap();
        let series_len = borrowed.timeseries[0].len();
        let old_whole_series_estimate = series_len * (2 * std::mem::size_of::<Value>() + 32);
        let scratch = conversion_scratch_bytes(&wire, false).unwrap();
        assert_eq!(scratch, scratch_without_exemplars);
        // High enough for decompressed body, decoder scratch, and histogram row,
        // but strictly below the legacy whole-series histogram estimate.
        let quota = (wire.len() + scratch + 16 * 1024) as u64;
        assert!(
            quota < old_whole_series_estimate as u64,
            "quota ({quota}) must be below whole-series estimate ({old_whole_series_estimate})"
        );

        let limiter = ServerMemoryLimiter::new(quota, OnExhaustedPolicy::Fail);
        let body = Bytes::from(crate::prom_store::snappy_compress(&wire).unwrap());
        let dropped = crate::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["prometheus_v2"]);
        let before = dropped.get();
        let decoded = decode_remote_write_v2(false, body.clone(), false, &limiter, 0)
            .await
            .unwrap();
        assert_eq!(decoded.histogram_count, 1);
        assert_eq!(decoded.exemplar_count, 0);
        assert!(decoded.exemplars.is_empty());
        assert_eq!(dropped.get() - before, exemplar_count as u64);
        drop(decoded);
        assert_eq!(limiter.used_bytes(), 0);

        // Retaining exemplars on the same payload and quota exceeds the memory limit.
        assert!(matches!(
            decode_remote_write_v2(false, body, true, &limiter, 0).await,
            Err(error::Error::MemoryLimitExceeded { .. })
        ));
        assert_eq!(limiter.used_bytes(), 0);
    }

    #[tokio::test]
    async fn test_large_symbols_do_not_reserve_body_multiples_or_retain_scratch() {
        let limiter = ServerMemoryLimiter::new(64 * 1024 * 1024, OnExhaustedPolicy::Fail);
        let mut request = request_with_sample(vec![(METRIC_NAME_LABEL, "metric")]);
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        let decoded = decode_remote_write_v2(false, body, false, &limiter, 0)
            .await
            .unwrap();
        let row_bytes = limiter.used_bytes();
        drop(decoded);

        request
            .symbols
            .extend((0..4096).map(|i| format!("unused_{i}")));
        let help_ref = request.symbols.len() as u32;
        request.symbols.push("x".repeat(4 * 1024 * 1024));
        request.timeseries[0].metadata = Some(Metadata {
            help_ref,
            ..Default::default()
        });
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        let decoded = decode_remote_write_v2(false, body, false, &limiter, 0)
            .await
            .unwrap();
        assert_eq!(decoded.sample_count, 1);
        assert_eq!(limiter.used_bytes(), row_bytes);
        drop(decoded);
        assert_eq!(limiter.used_bytes(), 0);
    }

    #[tokio::test]
    async fn test_fail_policy_counts_body_permits_when_reserving_scratch() {
        use http::StatusCode;

        let wire = Request {
            symbols: vec![String::new()],
            timeseries: Vec::new(),
        }
        .encode_to_vec();
        let body = Bytes::from(crate::prom_store::snappy_compress(&wire).unwrap());
        let limiter = ServerMemoryLimiter::new(2 * 1024, OnExhaustedPolicy::Fail);
        let held = limiter.try_acquire(body.len() as u64).unwrap();
        assert_eq!(held.granted_bytes(), 1024);

        // The decoded buffer takes the last KiB. Scratch can fit only if another
        // request owns the first KiB and can release it.
        for (body_reserved_bytes, expected) in [
            (0, StatusCode::TOO_MANY_REQUESTS),
            (held.granted_bytes(), StatusCode::PAYLOAD_TOO_LARGE),
        ] {
            let err =
                decode_remote_write_v2(false, body.clone(), false, &limiter, body_reserved_bytes)
                    .await
                    .err()
                    .unwrap();
            assert_eq!(error::error_to_http_status(&err), expected);
            assert_eq!(limiter.used_bytes(), held.granted_bytes());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_conversion_wait_timeout_is_retryable_but_oversized_requests_do_not_wait() {
        use common_error::ext::{ErrorExt, RetryHint};

        let limiter = ServerMemoryLimiter::new(64 * 1024, OnExhaustedPolicy::default());
        let occupied = limiter.try_acquire(60 * 1024).unwrap();
        let mut request = request_with_sample(vec![(METRIC_NAME_LABEL, "metric")]);
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        let error = decode_remote_write_v2(false, body, false, &limiter, 0)
            .await
            .err()
            .unwrap();
        assert_eq!(error.retry_hint(), RetryHint::Retryable);
        assert!(crate::error::status_code_to_http_status(&error.status_code()).is_server_error());
        assert_eq!(limiter.used_bytes(), occupied.granted_bytes());
        drop(occupied);

        request.timeseries[0].samples = vec![Sample::default(); 10_000];
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        let started = tokio::time::Instant::now();
        let error = decode_remote_write_v2(false, body, false, &limiter, 0)
            .await
            .err()
            .unwrap();
        assert!(matches!(error, error::Error::MemoryLimitExceeded { .. }));
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
        assert_eq!(limiter.used_bytes(), 0);
    }

    #[test]
    fn test_chunked_reservations_respect_small_and_shared_quotas() {
        let limiter =
            ServerMemoryLimiter::new(8192, common_memory_manager::OnExhaustedPolicy::Fail);
        let mut first = ConversionBudget::new(&limiter, 0).unwrap();
        let mut second = ConversionBudget::new(&limiter, 0).unwrap();
        first.reserve(Some(3000)).unwrap();
        second.reserve(Some(3000)).unwrap();
        assert!(limiter.used_bytes() <= 8192);
        assert!(first.reserve(Some(8192)).is_err());
        assert!(first.guard.granted_bytes() >= first.used_bytes);
        drop(second);
        first.reserve(Some(3000)).unwrap();
        assert!(first.guard.granted_bytes() >= first.used_bytes);
        first.used_bytes = u64::MAX;
        assert!(first.reserve(Some(1)).is_err());
        drop(first);
        assert_eq!(limiter.used_bytes(), 0);
    }

    #[test]
    fn test_schema_widening_reserves_null_padding() {
        let mut request = request_with_sample(vec![(METRIC_NAME_LABEL, "metric")]);
        let series = request.timeseries.pop().unwrap();
        let value = push_test_symbol(&mut request.symbols, "value");
        for index in 0..200 {
            let mut series = series.clone();
            let name = push_test_symbol(&mut request.symbols, &format!("label_{index}"));
            series.labels_refs.extend([name, value]);
            request.timeseries.push(series);
        }
        let body = request.encode_to_vec();
        let limiter = ServerMemoryLimiter::default();
        let budget = ConversionBudget::new(&limiter, 0).unwrap();
        let decoded =
            convert_remote_write_v2(BorrowedRequest::decode(&body).unwrap(), false, budget)
                .unwrap();
        let minimum = 200 * 202 * std::mem::size_of::<Value>();
        assert!(limiter.used_bytes() >= minimum as u64);
        let rows = decoded.samples.all_req().next().unwrap().rows.unwrap();
        assert_eq!(rows.schema.len(), 202);
        assert!(rows.rows.iter().all(|row| row.values.len() == 202));
        drop(decoded.memory_guard);
        assert_eq!(limiter.used_bytes(), 0);

        let limiter = ServerMemoryLimiter::new(
            minimum as u64 / 2,
            common_memory_manager::OnExhaustedPolicy::Fail,
        );
        let budget = ConversionBudget::new(&limiter, 0).unwrap();
        assert!(
            convert_remote_write_v2(BorrowedRequest::decode(&body).unwrap(), false, budget)
                .is_err()
        );
        assert_eq!(limiter.used_bytes(), 0);
    }

    #[test]
    fn test_utf8_labels_and_histogram_row_templates() {
        let labels = vec![
            (METRIC_NAME_LABEL, "metric"),
            ("service.name", "api"),
            ("区域", "西"),
            ("has-dash", "value"),
            ("empty", ""),
        ];
        let mut sample = request_with_sample(labels.clone());
        let name = push_test_symbol(&mut sample.symbols, "trace.id");
        let value = push_test_symbol(&mut sample.symbols, "abc");
        sample.timeseries[0].exemplars = vec![Exemplar {
            labels_refs: vec![name, value],
            ..Default::default()
        }];
        let decoded = decode_test_request(sample.clone()).unwrap();
        assert_eq!(decoded.exemplar_count, 1);
        assert_eq!(decoded.exemplars[&None][0].series_labels["区域"], "西");
        assert!(
            !decoded.exemplars[&None][0]
                .series_labels
                .contains_key("empty")
        );
        assert_eq!(decoded.exemplars[&None][0].labels["trace.id"], "abc");
        let (requests, _, _, _) = test_util::write_requests(sample).unwrap();
        let sample_rows = requests[0].rows.as_ref().unwrap();
        assert_eq!(sample_rows.schema.len(), 5);
        assert_eq!(sample_rows.schema[3].column_name, "区域");
        assert_eq!(
            sample_rows.rows[0].values[3].value_data,
            Some(ValueData::StringValue("西".into()))
        );

        let mut request = request_with_sample(labels);
        let value_name = push_test_symbol(&mut request.symbols, greptime_value());
        request.timeseries[0].labels_refs.extend([value_name, 0]);
        request.timeseries[0].samples.clear();
        request.timeseries[0].histograms = vec![
            Histogram {
                timestamp: i64::MIN,
                sum: 1.0,
                ..Default::default()
            },
            Histogram {
                timestamp: i64::MAX,
                sum: 2.0,
                ..Default::default()
            },
        ];
        let (_, requests, _, count) = test_util::write_requests(request.clone()).unwrap();
        assert_eq!(count, 2);
        let rows = requests[0].rows.as_ref().unwrap();
        assert_eq!(rows.schema.len(), 5);
        for (index, timestamp) in [i64::MIN, i64::MAX].into_iter().enumerate() {
            assert_eq!(
                rows.rows[index].values[0].value_data,
                Some(ValueData::TimestampMillisecondValue(timestamp))
            );
            assert_eq!(
                rows.rows[index].values[1].value_data,
                Some(encode_native_histogram(&request.timeseries[0].histograms[index]).unwrap())
            );
            assert_eq!(
                rows.rows[index].values[3].value_data,
                Some(ValueData::StringValue("西".into()))
            );
        }
        request.timeseries[0].histograms[1].schema = 99;
        assert!(test_util::write_requests(request).is_err());
    }

    #[test]
    fn test_into_context_req_rejects_invalid_requests() {
        let mut cases = Vec::new();

        cases.push((
            "missing metric name",
            request_with_sample(vec![("job", "api")]),
            "missing '__name__'",
        ));

        let mut request = request_with_sample(vec![(METRIC_NAME_LABEL, "metric")]);
        request.timeseries[0].labels_refs.push(1);
        cases.push((
            "odd label refs",
            request,
            "labels_refs must contain name/value pairs",
        ));

        let mut request = request_with_sample(vec![(METRIC_NAME_LABEL, "metric")]);
        request.timeseries[0].labels_refs[1] = 99;
        cases.push((
            "out of range symbol ref",
            request,
            "symbol reference 99 is out of range",
        ));

        let mut request = request_with_sample(vec![(METRIC_NAME_LABEL, "metric")]);
        request.symbols[0] = "not-empty".to_string();
        cases.push((
            "non-empty first symbol",
            request,
            "symbols must start with an empty string",
        ));

        cases.push((
            "repeated label name",
            request_with_sample(vec![
                (METRIC_NAME_LABEL, "metric"),
                ("job", ""),
                ("job", "worker"),
            ]),
            "label name `job` is repeated",
        ));

        cases.push((
            "empty label name",
            request_with_sample(vec![(METRIC_NAME_LABEL, "metric"), ("", "api")]),
            "invalid label name",
        ));

        cases.push((
            "empty metric name",
            request_with_sample(vec![(METRIC_NAME_LABEL, "")]),
            "label `__name__` value must not be empty",
        ));

        cases.push((
            "internal histogram label on samples",
            request_with_sample(vec![
                (METRIC_NAME_LABEL, "metric"),
                (greptime_native_histogram(), ""),
            ]),
            "conflicts with an internal native histogram label",
        ));

        cases.push((
            "int count with float zero count",
            request_with_histogram(Histogram {
                count: Some(Count::CountInt(1)),
                zero_count: Some(ZeroCount::ZeroCountFloat(0.5)),
                ..Default::default()
            }),
            "count and zero_count must use the same integer or float family",
        ));

        cases.push((
            "float count with int zero count",
            request_with_histogram(Histogram {
                count: Some(Count::CountFloat(1.0)),
                zero_count: Some(ZeroCount::ZeroCountInt(1)),
                ..Default::default()
            }),
            "count and zero_count must use the same integer or float family",
        ));

        cases.push((
            "reducible schema",
            request_with_histogram(Histogram {
                schema: 9,
                ..Default::default()
            }),
            "schema 9 must be reduced before ingestion",
        ));

        cases.push((
            "unsupported schema",
            request_with_histogram(Histogram {
                schema: 53,
                ..Default::default()
            }),
            "schema 53 is unsupported",
        ));

        cases.push((
            "standard schema with custom values",
            request_with_histogram(Histogram {
                schema: 1,
                custom_values: vec![1.0],
                ..Default::default()
            }),
            "standard native histogram must not use custom_values",
        ));

        cases.push((
            "custom values with inf",
            request_with_histogram(Histogram {
                schema: CUSTOM_BUCKETS_SCHEMA,
                custom_values: vec![f64::INFINITY],
                ..Default::default()
            }),
            "custom_values must not contain +Inf or NaN",
        ));

        cases.push((
            "custom values not sorted",
            request_with_histogram(Histogram {
                schema: CUSTOM_BUCKETS_SCHEMA,
                custom_values: vec![2.0, 1.0],
                ..Default::default()
            }),
            "custom_values must be sorted",
        ));

        cases.push((
            "custom schema with zero bucket",
            request_with_histogram(Histogram {
                schema: CUSTOM_BUCKETS_SCHEMA,
                zero_count: Some(ZeroCount::ZeroCountInt(1)),
                ..Default::default()
            }),
            "custom native histogram must not use a zero bucket",
        ));

        cases.push((
            "custom schema with negative buckets",
            request_with_histogram(Histogram {
                schema: CUSTOM_BUCKETS_SCHEMA,
                negative_spans: vec![BucketSpan {
                    offset: -1,
                    length: 1,
                }],
                negative_deltas: vec![1],
                ..Default::default()
            }),
            "custom native histogram must not use negative buckets",
        ));

        cases.push((
            "span count mismatch",
            request_with_histogram(Histogram {
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 2,
                }],
                positive_deltas: vec![1],
                ..Default::default()
            }),
            "positive spans describe 2 buckets, found 1",
        ));

        cases.push((
            "negative offset after first span",
            request_with_histogram(Histogram {
                count: Some(Count::CountInt(2)),
                positive_spans: vec![
                    BucketSpan {
                        offset: 0,
                        length: 1,
                    },
                    BucketSpan {
                        offset: -1,
                        length: 1,
                    },
                ],
                positive_deltas: vec![1, 0],
                ..Default::default()
            }),
            "positive span 2 has negative offset -1",
        ));

        cases.push((
            "negative custom span offset",
            request_with_histogram(Histogram {
                count: Some(Count::CountInt(1)),
                schema: CUSTOM_BUCKETS_SCHEMA,
                custom_values: vec![1.0],
                positive_spans: vec![BucketSpan {
                    offset: -1,
                    length: 1,
                }],
                positive_deltas: vec![1],
                ..Default::default()
            }),
            "positive span 1 has negative offset -1",
        ));

        cases.push((
            "integer bucket total mismatch",
            request_with_histogram(Histogram {
                count: Some(Count::CountInt(0)),
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_deltas: vec![1],
                ..Default::default()
            }),
            "has 1 observations in buckets, count is 0",
        ));

        cases.push((
            "negative float count",
            request_with_histogram(Histogram {
                count: Some(Count::CountFloat(-1.0)),
                ..Default::default()
            }),
            "float count must not be negative",
        ));

        cases.push((
            "negative float zero count",
            request_with_histogram(Histogram {
                count: Some(Count::CountFloat(0.0)),
                zero_count: Some(ZeroCount::ZeroCountFloat(-1.0)),
                ..Default::default()
            }),
            "float zero_count must not be negative",
        ));

        cases.push((
            "negative float bucket count",
            request_with_histogram(Histogram {
                count: Some(Count::CountFloat(0.0)),
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_counts: vec![-1.0],
                ..Default::default()
            }),
            "positive bucket 1 count must not be negative",
        ));

        cases.push((
            "custom span index out of range",
            request_with_histogram(Histogram {
                schema: CUSTOM_BUCKETS_SCHEMA,
                custom_values: vec![1.0],
                positive_spans: vec![BucketSpan {
                    offset: 2,
                    length: 1,
                }],
                positive_deltas: vec![1],
                ..Default::default()
            }),
            "positive bucket index 2 is out of range",
        ));

        for (name, request, expected) in cases {
            assert_invalid(name, request, expected);
        }

        for (name, request, column) in [
            (
                "timestamp label on samples",
                request_with_sample(vec![
                    (METRIC_NAME_LABEL, "metric"),
                    (greptime_timestamp(), "a"),
                ]),
                greptime_timestamp(),
            ),
            (
                "empty timestamp label on samples",
                request_with_sample(vec![
                    (METRIC_NAME_LABEL, "metric"),
                    (greptime_timestamp(), ""),
                ]),
                greptime_timestamp(),
            ),
            (
                "value label on samples",
                request_with_sample(vec![(METRIC_NAME_LABEL, "metric"), (greptime_value(), "a")]),
                greptime_value(),
            ),
            (
                "empty value label on samples",
                request_with_sample(vec![(METRIC_NAME_LABEL, "metric"), (greptime_value(), "")]),
                greptime_value(),
            ),
            (
                "timestamp label on histograms",
                test_util::request_with_labels_and_histograms(
                    vec![(METRIC_NAME_LABEL, "metric"), (greptime_timestamp(), "a")],
                    vec![test_util::histogram(1000)],
                ),
                greptime_timestamp(),
            ),
            (
                "empty timestamp label on histograms",
                test_util::request_with_labels_and_histograms(
                    vec![(METRIC_NAME_LABEL, "metric"), (greptime_timestamp(), "")],
                    vec![test_util::histogram(1000)],
                ),
                greptime_timestamp(),
            ),
        ] {
            let Err(error) = decode_test_request(request) else {
                panic!("{name}: expected decoder error");
            };
            assert!(
                error
                    .to_string()
                    .contains("conflicts with a reserved column")
                    && error.to_string().contains(column),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn test_into_context_req_allows_nan_observations_outside_buckets() {
        decode_test_request(request_with_histogram(Histogram {
            count: Some(Count::CountInt(2)),
            sum: f64::NAN,
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 1,
            }],
            positive_deltas: vec![1],
            ..Default::default()
        }))
        .unwrap();
    }

    #[test]
    fn test_into_context_req_treats_empty_label_values_as_missing() {
        let mut request = test_util::request_with_labels_and_samples(
            vec![
                (METRIC_NAME_LABEL, "metric"),
                ("empty_only", ""),
                ("job", ""),
            ],
            vec![Sample {
                value: 1.0,
                timestamp: 1000,
                start_timestamp: 0,
            }],
        );
        let metric_name = push_test_symbol(&mut request.symbols, METRIC_NAME_LABEL);
        let metric = push_test_symbol(&mut request.symbols, "metric");
        let job = push_test_symbol(&mut request.symbols, "job");
        let api = push_test_symbol(&mut request.symbols, "api");
        request.timeseries.push(TimeSeries {
            labels_refs: vec![metric_name, metric, job, api],
            samples: vec![Sample {
                value: 2.0,
                timestamp: 2000,
                start_timestamp: 0,
            }],
            ..Default::default()
        });

        let ctx_req = decode_test_request(request).unwrap();
        let rows = ctx_req.samples.all_req().next().unwrap().rows.unwrap();
        assert_eq!(
            rows.schema
                .iter()
                .map(|column| column.column_name.as_str())
                .collect::<Vec<_>>(),
            vec![greptime_timestamp(), greptime_value(), "job"]
        );
        let job = column_index(&rows.schema, "job");
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(rows.rows[0].values[job].value_data, None);
        assert_eq!(
            rows.rows[1].values[job].value_data,
            Some(ValueData::StringValue("api".into()))
        );
    }

    #[test]
    fn test_into_context_req_rejects_same_metric_samples_and_histograms() {
        let mut request = test_util::request_with_labels_and_samples(
            vec![(METRIC_NAME_LABEL, "metric")],
            vec![Sample {
                value: 1.0,
                timestamp: 1000,
                start_timestamp: 0,
            }],
        );
        request.timeseries[0].histograms.push(Histogram::default());

        assert_invalid(
            "same metric samples and histograms",
            request,
            "contains both samples and native histograms",
        );

        let mut request = test_util::request_with_labels_and_samples(
            vec![(METRIC_NAME_LABEL, "metric")],
            vec![Sample {
                value: 1.0,
                timestamp: 1000,
                start_timestamp: 0,
            }],
        );
        request.timeseries.push(TimeSeries {
            labels_refs: request.timeseries[0].labels_refs.clone(),
            histograms: vec![Histogram::default()],
            ..Default::default()
        });

        assert_invalid(
            "same metric samples and histograms across series",
            request,
            "contains both samples and native histograms",
        );
    }

    #[test]
    fn test_into_context_req_rejects_metric_kind_conflict_across_label_sets() {
        let request = Request {
            symbols: vec![
                "".to_string(),
                METRIC_NAME_LABEL.to_string(),
                "metric".to_string(),
                "job".to_string(),
                "api".to_string(),
                "worker".to_string(),
            ],
            timeseries: vec![
                TimeSeries {
                    labels_refs: vec![1, 2, 3, 4],
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: 1000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
                TimeSeries {
                    labels_refs: vec![1, 2, 3, 5],
                    histograms: vec![Histogram::default()],
                    ..Default::default()
                },
            ],
        };

        assert_invalid(
            "same metric kind conflict across label sets",
            request,
            "contains both samples and native histograms",
        );
    }

    #[test]
    fn test_into_context_req_validates_exponential_overflow_bucket_index() {
        for schema in [-4, 0, 8] {
            let max_index = exponential_overflow_bucket_index(schema).unwrap();
            for positive in [true, false] {
                let mut histogram = Histogram {
                    schema,
                    count: Some(Count::CountInt(1)),
                    ..Default::default()
                };
                if positive {
                    histogram.positive_spans = vec![BucketSpan {
                        offset: max_index,
                        length: 1,
                    }];
                    histogram.positive_deltas = vec![1];
                } else {
                    histogram.negative_spans = vec![BucketSpan {
                        offset: max_index,
                        length: 1,
                    }];
                    histogram.negative_deltas = vec![1];
                }
                decode_test_request(request_with_histogram(histogram.clone())).unwrap();

                let beyond = max_index + 1;
                if positive {
                    histogram.positive_spans[0].offset = beyond;
                } else {
                    histogram.negative_spans[0].offset = beyond;
                }
                assert_invalid(
                    "exponential overflow bucket index",
                    request_with_histogram(histogram),
                    &format!("bucket index {beyond} is out of range"),
                );
            }
        }
    }

    #[test]
    fn test_into_context_req_preserves_histogram_exemplars() {
        let request = Request {
            symbols: vec![
                "".to_string(),
                METRIC_NAME_LABEL.to_string(),
                "sample_metric".to_string(),
                "histogram_metric".to_string(),
            ],
            timeseries: vec![
                TimeSeries {
                    labels_refs: vec![1, 2],
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: 1000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
                TimeSeries {
                    labels_refs: vec![1, 3],
                    histograms: vec![Histogram::default()],
                    exemplars: vec![Exemplar::default()],
                    ..Default::default()
                },
            ],
        };

        let ctx_req = decode_test_request(request).unwrap();

        assert_eq!(ctx_req.sample_count, 1);
        assert_eq!(ctx_req.histogram_count, 1);
        assert_eq!(ctx_req.exemplar_count, 1);
        assert_eq!(
            ctx_req.exemplars[&None][0].metric.as_ref(),
            "histogram_metric"
        );
        assert_eq!(ctx_req.samples.all_req().count(), 1);
        assert_eq!(ctx_req.histograms.all_req().count(), 1);
    }

    #[test]
    fn test_into_context_req_converts_histogram_only_series() {
        let mut request =
            test_util::request_with_labels_and_samples(vec![(METRIC_NAME_LABEL, "metric")], vec![]);
        request.timeseries[0].histograms.push(Histogram::default());

        let ctx_req = decode_test_request(request).unwrap();

        assert_eq!(ctx_req.sample_count, 0);
        assert_eq!(ctx_req.histogram_count, 1);
        assert_eq!(ctx_req.samples.all_req().count(), 0);
        let mut inserts = ctx_req.histograms.all_req().collect::<Vec<_>>();
        assert_eq!(inserts.len(), 1);

        let request = inserts.pop().unwrap();
        assert_eq!(request.table_name, "metric");
        let rows = request.rows.unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(
            rows.schema
                .iter()
                .map(|col| col.column_name.as_str())
                .collect::<Vec<_>>(),
            vec![greptime_timestamp(), greptime_native_histogram()]
        );
        assert_eq!(
            rows.rows[0].values[0].value_data,
            Some(ValueData::TimestampMillisecondValue(0))
        );
        assert_eq!(
            histogram_field_value(&rows, 0, SCHEMA_FIELD),
            Some(ValueData::I32Value(0))
        );
        assert_eq!(
            histogram_field_value(&rows, 0, COUNT_I64_FIELD),
            Some(ValueData::I64Value(0))
        );
        assert_eq!(histogram_field_value(&rows, 0, COUNT_F64_FIELD), None);
    }

    #[test]
    fn test_into_context_req_preserves_histogram_start_timestamp() {
        let ctx_req = decode_test_request(test_util::request_with_labels_and_histograms(
            vec![(METRIC_NAME_LABEL, "metric")],
            vec![Histogram {
                timestamp: 2000,
                start_timestamp: 1000,
                ..Default::default()
            }],
        ))
        .unwrap();

        let mut inserts = ctx_req.histograms.all_req().collect::<Vec<_>>();
        let rows = inserts.pop().unwrap().rows.unwrap();

        assert_eq!(
            histogram_field_value(&rows, 0, START_TIMESTAMP_FIELD),
            Some(ValueData::TimestampMillisecondValue(1000))
        );
    }

    #[test]
    fn test_into_context_req_preserves_exponential_zero_threshold() {
        for zero_threshold in [-1.0, f64::NAN] {
            let ctx_req = decode_test_request(request_with_histogram(Histogram {
                zero_threshold,
                ..Default::default()
            }))
            .unwrap();
            let rows = ctx_req.histograms.all_req().next().unwrap().rows.unwrap();
            let Some(ValueData::F64Value(actual)) =
                histogram_field_value(&rows, 0, ZERO_THRESHOLD_FIELD)
            else {
                panic!("expected zero threshold");
            };

            assert_eq!(zero_threshold.to_bits(), actual.to_bits());
        }
    }

    #[test]
    fn test_into_context_req_rejects_internal_histogram_labels() {
        let mut request = test_util::request_with_labels_and_samples(
            vec![
                (METRIC_NAME_LABEL, "metric"),
                (greptime_native_histogram(), "user_value"),
            ],
            vec![],
        );
        request.timeseries[0].histograms.push(Histogram::default());

        let err = match decode_test_request(request) {
            Ok(_) => panic!("expected invalid request error"),
            Err(err) => err,
        };
        assert_eq!(
            err.to_string(),
            "Invalid prometheus remote request, msg: remote write v2 label `greptime_native_histogram` conflicts with an internal native histogram label"
        );
    }

    #[test]
    fn test_rejects_legacy_histogram_label_after_prefix_change() {
        set_default_prefix(Some("custom")).unwrap();
        assert_eq!(greptime_native_histogram(), "custom_native_histogram");

        let err = ensure_no_internal_histogram_labels(&vec![(
            NATIVE_HISTOGRAM_FIELD,
            "user_value".to_string(),
        )])
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("conflicts with an internal native histogram label")
        );
    }

    #[test]
    fn test_into_context_req_converts_int_and_float_histograms_to_one_schema() {
        let float_histogram = Histogram {
            count: Some(api::greptime_proto::io::prometheus::write::v2::histogram::Count::CountFloat(6.0)),
            zero_count: Some(
                api::greptime_proto::io::prometheus::write::v2::histogram::ZeroCount::ZeroCountFloat(
                    0.5,
                ),
            ),
            positive_counts: vec![2.0, 3.5],
            positive_spans: vec![api::greptime_proto::io::prometheus::write::v2::BucketSpan {
                offset: 3,
                length: 2,
            }],
            timestamp: 2000,
            ..Default::default()
        };
        let request = Request {
            symbols: vec![
                "".to_string(),
                METRIC_NAME_LABEL.to_string(),
                "metric".to_string(),
            ],
            timeseries: vec![
                TimeSeries {
                    labels_refs: vec![1, 2],
                    histograms: vec![test_util::histogram(1000)],
                    ..Default::default()
                },
                TimeSeries {
                    labels_refs: vec![1, 2],
                    histograms: vec![float_histogram],
                    ..Default::default()
                },
            ],
        };

        let ctx_req = decode_test_request(request).unwrap();

        assert_eq!(ctx_req.histogram_count, 2);
        let mut inserts = ctx_req.histograms.all_req().collect::<Vec<_>>();
        assert_eq!(inserts.len(), 1);
        let rows = inserts.pop().unwrap().rows.unwrap();
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(
            rows.schema
                .iter()
                .map(|col| col.column_name.as_str())
                .collect::<Vec<_>>(),
            vec![greptime_timestamp(), greptime_native_histogram()]
        );

        assert_eq!(
            histogram_field_value(&rows, 0, COUNT_I64_FIELD),
            Some(ValueData::I64Value(0))
        );
        assert_eq!(histogram_field_value(&rows, 0, COUNT_F64_FIELD), None);
        assert!(matches!(
            histogram_field_value(&rows, 0, POSITIVE_BUCKETS_I64_FIELD),
            Some(ValueData::ListValue(_))
        ));
        assert!(is_empty_list(histogram_field_value(
            &rows,
            0,
            POSITIVE_BUCKETS_F64_FIELD
        )));

        assert_eq!(histogram_field_value(&rows, 1, COUNT_I64_FIELD), None);
        assert_eq!(
            histogram_field_value(&rows, 1, COUNT_F64_FIELD),
            Some(ValueData::F64Value(6.0))
        );
        assert!(is_empty_list(histogram_field_value(
            &rows,
            1,
            POSITIVE_BUCKETS_I64_FIELD
        )));
        assert!(matches!(
            histogram_field_value(&rows, 1, POSITIVE_BUCKETS_F64_FIELD),
            Some(ValueData::ListValue(_))
        ));
    }

    fn decode_wire(wire: &[u8]) -> Result<RemoteWriteV2WriteRequests> {
        decode_wire_with_exemplars(wire, true)
    }

    fn decode_wire_with_exemplars(
        wire: &[u8],
        store_exemplars: bool,
    ) -> Result<RemoteWriteV2WriteRequests> {
        let body = Bytes::from(crate::prom_store::snappy_compress(wire).unwrap());
        decode_v2_on_test_runtime_with_exemplars(false, body, store_exemplars)
    }

    /// Runs the async (charged) v2 decoder on a throwaway runtime so plain
    /// `#[test]` callers can stay synchronous.
    fn decode_v2_on_test_runtime(is_zstd: bool, body: Bytes) -> Result<RemoteWriteV2WriteRequests> {
        decode_v2_on_test_runtime_with_exemplars(is_zstd, body, true)
    }

    fn decode_v2_on_test_runtime_with_exemplars(
        is_zstd: bool,
        body: Bytes,
        store_exemplars: bool,
    ) -> Result<RemoteWriteV2WriteRequests> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(decode_remote_write_v2(
                is_zstd,
                body,
                store_exemplars,
                &ServerMemoryLimiter::default(),
                0,
            ))
    }

    fn decode_wire_error(wire: &[u8], name: &str) -> error::Error {
        match decode_wire(wire) {
            Ok(_) => panic!("{name}: expected decoder error"),
            Err(error) => error,
        }
    }

    fn request_wire(symbols: &[&str], series: &[Vec<u8>]) -> Vec<u8> {
        let mut wire = Vec::new();
        for symbol in symbols {
            wire.extend(string_field(4, symbol.as_bytes()));
        }
        for series in series {
            wire.extend(encoded_message_field(5, series));
        }
        wire
    }

    fn series_wire(labels_refs: &[u32], leaf_tag: u32, leaf: &[u8]) -> Vec<u8> {
        let mut series = packed_u32_field(1, labels_refs);
        series.extend(encoded_message_field(leaf_tag, leaf));
        series
    }

    fn string_field(tag: u32, value: &[u8]) -> Vec<u8> {
        encoded_message_field(tag, value)
    }

    fn encoded_message_field(tag: u32, value: &[u8]) -> Vec<u8> {
        let mut field = Vec::new();
        prost::encoding::encode_key(tag, WireType::LengthDelimited, &mut field);
        prost::encoding::encode_varint(u64::try_from(value.len()).unwrap(), &mut field);
        field.extend_from_slice(value);
        field
    }

    fn varint_field(tag: u32, value: u64) -> Vec<u8> {
        let mut field = Vec::new();
        prost::encoding::encode_key(tag, WireType::Varint, &mut field);
        prost::encoding::encode_varint(value, &mut field);
        field
    }

    fn packed_u32_field(tag: u32, values: &[u32]) -> Vec<u8> {
        let mut packed = Vec::new();
        for value in values {
            prost::encoding::encode_varint(u64::from(*value), &mut packed);
        }
        encoded_message_field(tag, &packed)
    }

    fn request_with_sample(labels: Vec<(&str, &str)>) -> Request {
        test_util::request_with_labels_and_samples(
            labels,
            vec![Sample {
                value: 1.0,
                timestamp: 1000,
                start_timestamp: 0,
            }],
        )
    }

    fn request_with_histogram(histogram: Histogram) -> Request {
        test_util::request_with_labels_and_histograms(
            vec![(METRIC_NAME_LABEL, "metric")],
            vec![histogram],
        )
    }

    fn decode_test_request(request: Request) -> Result<RemoteWriteV2WriteRequests> {
        decode_test_request_with_exemplars(request, true)
    }

    fn decode_test_request_with_exemplars(
        request: Request,
        store_exemplars: bool,
    ) -> Result<RemoteWriteV2WriteRequests> {
        let body =
            Bytes::from(crate::prom_store::snappy_compress(&request.encode_to_vec()).unwrap());
        decode_v2_on_test_runtime_with_exemplars(false, body, store_exemplars)
    }

    fn assert_invalid(name: &str, request: Request, expected: &str) {
        let err = match decode_test_request(request) {
            Ok(_) => panic!("{name}: expected invalid request error"),
            Err(err) => err,
        };
        assert!(
            matches!(err, error::Error::InvalidPromRemoteRequest { .. }),
            "{name}: expected invalid request error, got {err}"
        );
        assert!(
            err.to_string().contains(expected),
            "{name}: expected error containing {expected:?}, got {err}"
        );
    }

    fn column_index(schema: &[ColumnSchema], column_name: &str) -> usize {
        schema
            .iter()
            .position(|column| column.column_name == column_name)
            .unwrap()
    }

    fn histogram_field_value(rows: &Rows, row_idx: usize, field_name: &str) -> Option<ValueData> {
        let histogram_idx = column_index(&rows.schema, greptime_native_histogram());
        let Some(ValueData::StructValue(histogram)) =
            &rows.rows[row_idx].values[histogram_idx].value_data
        else {
            panic!("expected native histogram struct value");
        };
        let field_idx = NATIVE_HISTOGRAM_FIELD_NAMES
            .iter()
            .position(|name| *name == field_name)
            .unwrap();
        histogram.items[field_idx].value_data.clone()
    }

    fn is_empty_list(value: Option<ValueData>) -> bool {
        matches!(value, Some(ValueData::ListValue(list)) if list.items.is_empty())
    }

    fn push_test_symbol(symbols: &mut Vec<String>, symbol: &str) -> u32 {
        if let Some(idx) = symbols.iter().position(|s| s == symbol) {
            return idx as u32;
        }
        let idx = symbols.len();
        symbols.push(symbol.to_string());
        idx as u32
    }

    /// One sample-carrying test series: `(labels, metric_type, unit)`.
    type MetadataSeries<'a> = (Vec<(&'a str, &'a str)>, i32, Option<&'a str>);

    fn metadata_request(series: Vec<MetadataSeries<'_>>) -> Request {
        let mut symbols = vec!["".to_string()];
        let timeseries = series
            .into_iter()
            .map(|(labels, metric_type, unit)| {
                let mut labels_refs = Vec::with_capacity(labels.len() * 2);
                for (name, value) in labels {
                    labels_refs.push(push_test_symbol(&mut symbols, name));
                    labels_refs.push(push_test_symbol(&mut symbols, value));
                }
                let unit_ref = unit.map_or(0, |unit| push_test_symbol(&mut symbols, unit));
                TimeSeries {
                    labels_refs,
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: 1000,
                        start_timestamp: 0,
                    }],
                    histograms: Vec::new(),
                    exemplars: Vec::new(),
                    metadata: Some(Metadata {
                        r#type: metric_type,
                        help_ref: 0,
                        unit_ref,
                    }),
                }
            })
            .collect();
        Request {
            symbols,
            timeseries,
        }
    }

    type DecodedIndex = std::collections::BTreeMap<
        String,
        std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>,
    >;

    fn decoded_index(request: Request) -> DecodedIndex {
        let encoded = decode_test_request(request)
            .unwrap()
            .semantic_index
            .encode("public")
            .expect("non-empty semantic index");
        serde_json::from_str(&encoded).unwrap()
    }

    #[test]
    fn test_metadata_stamps_semantic_index() {
        use table::requests::METADATA_QUALITY_DECLARED;

        let index = decoded_index(metadata_request(vec![
            (
                vec![(METRIC_NAME_LABEL, "http_requests_total")],
                metadata::MetricType::Counter as i32,
                Some("seconds"),
            ),
            (
                vec![(METRIC_NAME_LABEL, "queue_depth")],
                metadata::MetricType::Gauge as i32,
                // Outside the OpenMetrics base set: dropped, not passed through.
                Some("requests"),
            ),
        ]));

        let tables = &index["public"];
        let typed = &tables["http_requests_total"];
        assert_eq!(typed[SEMANTIC_METRIC_TYPE], "counter");
        assert_eq!(
            typed[SEMANTIC_METRIC_METADATA_QUALITY],
            METADATA_QUALITY_DECLARED
        );
        assert_eq!(typed[SEMANTIC_METRIC_UNIT], "s");

        let unitless = &tables["queue_depth"];
        assert_eq!(unitless[SEMANTIC_METRIC_TYPE], "gauge");
        assert!(!unitless.contains_key(SEMANTIC_METRIC_UNIT));
    }

    #[test]
    fn test_metadata_unspecified_stamps_unit_but_not_type() {
        let index = decoded_index(metadata_request(vec![(
            vec![(METRIC_NAME_LABEL, "untyped_total")],
            metadata::MetricType::Unspecified as i32,
            Some("seconds"),
        )]));
        let untyped = &index["public"]["untyped_total"];
        assert_eq!(untyped[SEMANTIC_METRIC_UNIT], "s");
        assert!(!untyped.contains_key(SEMANTIC_METRIC_TYPE));
        assert!(!untyped.contains_key(SEMANTIC_METRIC_METADATA_QUALITY));

        let requests = decode_test_request(metadata_request(vec![(
            vec![(METRIC_NAME_LABEL, "untyped_unitless_total")],
            metadata::MetricType::Unspecified as i32,
            None,
        )]))
        .unwrap();
        assert!(requests.semantic_index.is_empty());

        // No metadata at all behaves the same.
        let requests = decode_test_request(test_util::request_with_labels_and_samples(
            vec![(METRIC_NAME_LABEL, "bare_total")],
            vec![Sample {
                value: 1.0,
                timestamp: 1000,
                start_timestamp: 0,
            }],
        ))
        .unwrap();
        assert!(requests.semantic_index.is_empty());
    }

    #[test]
    fn test_metadata_type_conflict_collapses_to_mixed() {
        let index = decoded_index(metadata_request(vec![
            (
                vec![(METRIC_NAME_LABEL, "flappy_metric"), ("job", "a")],
                metadata::MetricType::Counter as i32,
                None,
            ),
            (
                vec![(METRIC_NAME_LABEL, "flappy_metric"), ("job", "b")],
                metadata::MetricType::Gauge as i32,
                None,
            ),
        ]));
        assert_eq!(
            index["public"]["flappy_metric"][SEMANTIC_METRIC_TYPE],
            "mixed"
        );
    }

    #[test]
    fn test_metadata_schema_overrides_stay_apart() {
        // The same metric name written into two schemas by one request must not
        // collapse each other's metadata.
        let index = decoded_index(metadata_request(vec![
            (
                vec![(METRIC_NAME_LABEL, "cpu_usage")],
                metadata::MetricType::Counter as i32,
                None,
            ),
            (
                vec![
                    (METRIC_NAME_LABEL, "cpu_usage"),
                    (DATABASE_LABEL, "tenant_b"),
                ],
                metadata::MetricType::Gauge as i32,
                None,
            ),
        ]));
        assert_eq!(
            index["public"]["cpu_usage"][SEMANTIC_METRIC_TYPE],
            "counter"
        );
        assert_eq!(
            index["tenant_b"]["cpu_usage"][SEMANTIC_METRIC_TYPE],
            "gauge"
        );
    }

    #[test]
    fn test_metadata_out_of_range_refs_are_rejected() {
        let mut request = metadata_request(vec![(
            vec![(METRIC_NAME_LABEL, "broken_total")],
            metadata::MetricType::Counter as i32,
            None,
        )]);
        request.timeseries[0].metadata.as_mut().unwrap().unit_ref = 999;
        let err = decode_test_request(request).err().unwrap();
        assert!(err.to_string().contains("out of range"), "{err}");

        // unit_ref must be validated even when the type is UNSPECIFIED
        // (which persists nothing).
        let mut request = metadata_request(vec![(
            vec![(METRIC_NAME_LABEL, "broken_total")],
            metadata::MetricType::Unspecified as i32,
            None,
        )]);
        request.timeseries[0].metadata.as_mut().unwrap().unit_ref = 999;
        let err = decode_test_request(request).err().unwrap();
        assert!(err.to_string().contains("out of range"), "{err}");

        // help_ref is validated although help is never persisted.
        let mut request = metadata_request(vec![(
            vec![(METRIC_NAME_LABEL, "broken_total")],
            metadata::MetricType::Counter as i32,
            None,
        )]);
        request.timeseries[0].metadata.as_mut().unwrap().help_ref = 999;
        let err = decode_test_request(request).err().unwrap();
        assert!(err.to_string().contains("out of range"), "{err}");
    }
}
