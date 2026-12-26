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

//! Decoding of Prometheus remote write protobuf payloads.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use api::prom_store::remote::{Exemplar, Sample};
use bytes::Buf;
use common_query::prelude::{greptime_timestamp, greptime_value};
use pipeline::{
    ContextReq, GreptimePipelineParams, PipelineContext, PipelineDefinition, encode_f64_bits,
};
use prost::DecodeError;
use prost::encoding::message::merge;
use prost::encoding::{WireType, check_wire_type, decode_key, decode_varint};
use session::context::{Channel, QueryContextRef};
use snafu::OptionExt;
use vrl::prelude::NotNan;
use vrl::value::{KeyString, Value as VrlValue};

use crate::error::InternalSnafu;
use crate::http::event::PipelineIngestRequest;
use crate::pipeline::run_pipeline;
use crate::prom_remote_write::row_builder::{PromCtx, TablesBuilder};
use crate::prom_remote_write::types::{PromLabel, RawBytes};
use crate::prom_remote_write::validation::{PromValidationMode, validate_label_name};
#[allow(deprecated)]
use crate::prom_store::{
    DATABASE_LABEL_ALT_BYTES, DATABASE_LABEL_BYTES, METRIC_NAME_LABEL_BYTES,
    PHYSICAL_TABLE_LABEL_ALT_BYTES, PHYSICAL_TABLE_LABEL_BYTES, SCHEMA_LABEL_BYTES,
};
use crate::query_handler::PipelineHandlerRef;
use crate::repeated_field::{Clear, RepeatedField};

#[derive(Default, Debug)]
pub(crate) struct PromTimeSeries {
    pub(crate) table_name: String,
    pub(crate) schema: Option<String>,
    pub(crate) physical_table: Option<String>,

    pub(crate) labels: RepeatedField<PromLabel>,
    pub(crate) samples: RepeatedField<Sample>,
    exemplars: Vec<Exemplar>,
    dropped_exemplars: u64,
    label_names: HashSet<RawBytes>,
    duplicate_labels: bool,
}

impl Clear for PromTimeSeries {
    fn clear(&mut self) {
        self.table_name.clear();
        self.schema.clear();
        self.physical_table.clear();
        // Labels borrow from the request buffer, which may be replaced after this reset.
        for label in self.labels.iter_mut() {
            label.clear();
        }
        self.labels.clear();
        self.samples.clear();
        self.exemplars.clear();
        self.dropped_exemplars = 0;
        self.label_names.clear();
        self.duplicate_labels = false;
    }
}

impl PromTimeSeries {
    pub fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut &[u8],
        prom_validation_mode: PromValidationMode,
        store_exemplars: bool,
    ) -> Result<(), DecodeError> {
        const STRUCT_NAME: &str = "PromTimeSeries";
        match tag {
            1u32 => {
                let label = self.labels.push_default();

                let len = decode_varint(buf).map_err(|mut error| {
                    error.push(STRUCT_NAME, "labels");
                    error
                })?;
                let remaining = buf.remaining();
                if len > remaining as u64 {
                    return Err(DecodeError::new("buffer underflow"));
                }

                let limit = remaining - len as usize;
                while buf.remaining() > limit {
                    let (tag, wire_type) = decode_key(buf)?;
                    label.merge_field(tag, wire_type, buf)?;
                }
                if buf.remaining() != limit {
                    return Err(DecodeError::new("delimited length exceeded"));
                }

                self.duplicate_labels |= !self.label_names.insert(label.name);
                #[allow(deprecated)]
                let is_special_label = match label.name {
                    METRIC_NAME_LABEL_BYTES => {
                        self.table_name = prom_validation_mode.decode_string(label.value)?;
                        true
                    }
                    SCHEMA_LABEL_BYTES => {
                        self.schema = Some(prom_validation_mode.decode_string(label.value)?);
                        true
                    }
                    DATABASE_LABEL_BYTES | DATABASE_LABEL_ALT_BYTES => {
                        if self.schema.is_none() {
                            self.schema = Some(prom_validation_mode.decode_string(label.value)?);
                        }
                        true
                    }
                    PHYSICAL_TABLE_LABEL_BYTES | PHYSICAL_TABLE_LABEL_ALT_BYTES => {
                        self.physical_table =
                            Some(prom_validation_mode.decode_string(label.value)?);
                        true
                    }
                    _ => false,
                };
                if is_special_label {
                    label.clear();
                    self.labels.truncate(self.labels.len() - 1);
                }

                Ok(())
            }
            2u32 => {
                let sample = self.samples.push_default();
                merge(WireType::LengthDelimited, sample, buf, Default::default()).map_err(
                    |mut error| {
                        error.push(STRUCT_NAME, "samples");
                        error
                    },
                )?;
                Ok(())
            }
            3u32 => {
                if store_exemplars {
                    let mut exemplar = Exemplar::default();
                    merge(wire_type, &mut exemplar, buf, Default::default())?;
                    self.exemplars.push(exemplar);
                } else {
                    check_wire_type(WireType::LengthDelimited, wire_type)?;
                    prost::encoding::skip_field(wire_type, tag, buf, Default::default())?;
                    self.dropped_exemplars += 1;
                }
                Ok(())
            }
            4u32 => Err(DecodeError::new(
                "remote write v1 native histogram ingestion is unsupported; use remote write v2",
            )),
            _ => prost::encoding::skip_field(wire_type, tag, buf, Default::default()),
        }
    }

    fn add_to_table_data<'a>(
        &mut self,
        table_builders: &mut TablesBuilder<'a>,
        prom_validation_mode: PromValidationMode,
    ) -> Result<(), DecodeError> {
        let label_num = self.labels.len();
        let row_num = self.samples.len();

        if !self.exemplars.is_empty() {
            if self.table_name.is_empty() {
                return Err(DecodeError::new("exemplar series requires a metric name"));
            }
            let inherited = self
                .labels
                .iter()
                .map(|label| {
                    Ok((
                        prom_validation_mode
                            .decode_label_name(label.name)?
                            .to_string(),
                        prom_validation_mode.decode_string(label.value)?,
                    ))
                })
                .collect::<Result<Vec<_>, DecodeError>>()?;
            let mut inherited = crate::exemplar::labels(inherited, false, validate_label_name)
                .map_err(|error| DecodeError::new(error.to_string()))?;
            inherited.retain(|_, value| !value.is_empty());
            let inherited = Arc::new(inherited);
            let metric: Arc<str> = self.table_name.as_str().into();
            for exemplar in self.exemplars.drain(..) {
                let observation: crate::error::Result<_> = (|| {
                    let labels = crate::exemplar::labels(
                        exemplar
                            .labels
                            .into_iter()
                            .map(|label| (label.name, label.value)),
                        true,
                        validate_label_name,
                    )?;
                    Ok(crate::exemplar::Exemplar {
                        metric: metric.clone(),
                        series_labels: inherited.clone(),
                        timestamp: crate::exemplar::timestamp_from_millis(exemplar.timestamp)?,
                        value: exemplar.value,
                        labels,
                    })
                })();
                let observation = match observation {
                    Ok(observation) => observation,
                    Err(_) => {
                        table_builders.dropped_exemplars += 1;
                        continue;
                    }
                };
                table_builders
                    .exemplars
                    .entry(self.schema.clone())
                    .or_default()
                    .push(observation);
            }
        }
        if row_num == 0 {
            return Ok(());
        }
        let prom_ctx = PromCtx {
            schema: self.schema.take(),
            physical_table: self.physical_table.take(),
        };

        let table_data = table_builders.get_or_create_table_builder(
            prom_ctx,
            std::mem::take(&mut self.table_name),
            label_num,
            row_num,
        );
        table_data.add_labels_and_samples(
            self.labels.as_slice(),
            self.samples.as_slice(),
            prom_validation_mode,
        )?;

        Ok(())
    }
}

#[derive(Default, Debug)]
pub struct PromWriteRequest<'a> {
    pub(crate) table_data: TablesBuilder<'a>,
    series: PromTimeSeries,
}

impl<'a> Clear for PromWriteRequest<'a> {
    fn clear(&mut self) {
        self.series.clear();
        self.table_data.clear();
    }
}

impl<'a> PromWriteRequest<'a> {
    pub fn as_row_insert_requests(&mut self) -> ContextReq {
        self.table_data.as_insert_requests()
    }

    pub fn decode(
        &mut self,
        buf: Vec<u8>,
        prom_validation_mode: PromValidationMode,
        store_exemplars: bool,
        processor: &mut PromSeriesProcessor,
    ) -> Result<(), DecodeError> {
        const STRUCT_NAME: &str = "PromWriteRequest";
        self.clear();
        self.table_data.set_raw_data(buf);
        let mut offset = 0;
        while offset < self.table_data.raw_data.len() {
            let mut should_add_to_table_data = false;
            let mut decoded_timeseries = false;
            {
                let raw_data = &self.table_data.raw_data;
                let buf = &mut &raw_data[offset..];
                let (tag, wire_type) = decode_key(buf)?;
                if wire_type != WireType::LengthDelimited {
                    return Err(DecodeError::new(format!(
                        "invalid wire type: {:?}",
                        wire_type
                    )));
                }
                match tag {
                    1u32 => {
                        let len = decode_varint(buf).map_err(|mut e| {
                            e.push(STRUCT_NAME, "timeseries");
                            e
                        })?;
                        let remaining = buf.remaining();
                        if len > remaining as u64 {
                            return Err(DecodeError::new("buffer underflow"));
                        }

                        let limit = remaining - len as usize;
                        while buf.remaining() > limit {
                            let (tag, wire_type) = decode_key(buf)?;
                            self.series.merge_field(
                                tag,
                                wire_type,
                                buf,
                                prom_validation_mode,
                                store_exemplars,
                            )?;
                        }
                        if buf.remaining() != limit {
                            return Err(DecodeError::new("delimited length exceeded"));
                        }

                        if self.series.duplicate_labels {
                            return Err(DecodeError::new(
                                "Remote Write series has repeated label names",
                            ));
                        }
                        if let Some(label) = self.series.labels.iter().find(|label| {
                            label.name == greptime_timestamp().as_bytes()
                                || label.name == greptime_value().as_bytes()
                        }) {
                            return Err(DecodeError::new(format!(
                                "Label `{}` conflicts with a reserved column",
                                String::from_utf8_lossy(label.name)
                            )));
                        }
                        if processor.use_pipeline && !self.series.exemplars.is_empty() {
                            return Err(DecodeError::new(
                                "Remote Write pipelines with exemplars are unsupported",
                            ));
                        }
                        if processor.use_pipeline {
                            processor.consume_series_to_pipeline_map(
                                &mut self.series,
                                prom_validation_mode,
                            )?;
                        } else {
                            should_add_to_table_data = true;
                        }

                        decoded_timeseries = true;
                    }
                    3u32 => {
                        prost::encoding::skip_field(wire_type, tag, buf, Default::default())?;
                    }
                    _ => prost::encoding::skip_field(wire_type, tag, buf, Default::default())?,
                }
                offset = raw_data.len() - buf.remaining();
            }

            if should_add_to_table_data {
                self.series
                    .add_to_table_data(&mut self.table_data, prom_validation_mode)?;
            }

            if decoded_timeseries {
                self.table_data.dropped_exemplars += self.series.dropped_exemplars;
                self.series.clear();
            }
        }

        if self.table_data.dropped_exemplars > 0 {
            crate::metrics::EXEMPLARS_DROPPED_TOTAL
                .with_label_values(&["prometheus_v1"])
                .inc_by(self.table_data.dropped_exemplars);
        }

        Ok(())
    }
}

/// Hook injected into the PromWriteRequest decoding process.
pub struct PromSeriesProcessor {
    use_pipeline: bool,
    pub(crate) table_values: BTreeMap<String, Vec<VrlValue>>,

    pub(crate) pipeline_handler: Option<PipelineHandlerRef>,
    pub(crate) query_ctx: Option<QueryContextRef>,
    pub(crate) pipeline_def: Option<PipelineDefinition>,
}

impl PromSeriesProcessor {
    pub fn default_processor() -> Self {
        Self {
            use_pipeline: false,
            table_values: BTreeMap::new(),
            pipeline_handler: None,
            query_ctx: None,
            pipeline_def: None,
        }
    }

    /// Returns whether decoded series should go through the configured pipeline.
    pub fn use_pipeline(&self) -> bool {
        self.use_pipeline
    }

    pub fn set_pipeline(
        &mut self,
        handler: PipelineHandlerRef,
        query_ctx: QueryContextRef,
        pipeline_def: PipelineDefinition,
    ) {
        self.use_pipeline = true;
        self.pipeline_handler = Some(handler);
        self.query_ctx = Some(query_ctx);
        self.pipeline_def = Some(pipeline_def);
    }

    pub(crate) fn consume_series_to_pipeline_map(
        &mut self,
        series: &mut PromTimeSeries,
        prom_validation_mode: PromValidationMode,
    ) -> Result<(), DecodeError> {
        let mut vec_pipeline_map = Vec::new();
        let mut pipeline_map = BTreeMap::new();
        for l in series.labels.iter() {
            let name = prom_validation_mode.decode_label_name(l.name)?;
            let value = prom_validation_mode.decode_string(l.value)?;
            if value.is_empty() {
                continue;
            }
            pipeline_map.insert(KeyString::from(name), VrlValue::Bytes(value.into()));
        }

        let one_sample = series.samples.len() == 1;

        for s in series.samples.iter() {
            let value = match NotNan::new(s.value) {
                Ok(value) => VrlValue::Float(value),
                Err(_) => encode_f64_bits(s.value),
            };

            let timestamp = s.timestamp;
            pipeline_map.insert(
                KeyString::from(greptime_timestamp()),
                VrlValue::Integer(timestamp),
            );
            pipeline_map.insert(KeyString::from(greptime_value()), value);
            if one_sample {
                vec_pipeline_map.push(VrlValue::Object(pipeline_map));
                break;
            } else {
                vec_pipeline_map.push(VrlValue::Object(pipeline_map.clone()));
            }
        }

        let table_name = std::mem::take(&mut series.table_name);
        match self.table_values.entry(table_name) {
            Entry::Occupied(mut occupied_entry) => {
                occupied_entry.get_mut().append(&mut vec_pipeline_map);
            }
            Entry::Vacant(vacant_entry) => {
                vacant_entry.insert(vec_pipeline_map);
            }
        }

        Ok(())
    }

    pub async fn exec_pipeline(&mut self) -> crate::error::Result<ContextReq> {
        let handler = self.pipeline_handler.as_ref().context(InternalSnafu {
            err_msg: "pipeline handler is not set",
        })?;
        let pipeline_def = self.pipeline_def.as_ref().context(InternalSnafu {
            err_msg: "pipeline definition is not set",
        })?;
        let pipeline_param = GreptimePipelineParams::default();
        let query_ctx = self.query_ctx.as_ref().context(InternalSnafu {
            err_msg: "query context is not set",
        })?;

        // COPY FROM STDIN uses a Postgres session but carries the same remote-write values.
        let pipeline_ctx = PipelineContext::new(pipeline_def, &pipeline_param, Channel::Prometheus);

        let mut req = ContextReq::default();
        let table_values = std::mem::take(&mut self.table_values);
        for (table_name, pipeline_maps) in table_values.into_iter() {
            let pipeline_req = PipelineIngestRequest {
                table: table_name,
                values: pipeline_maps,
            };
            let row_req =
                run_pipeline(handler, &pipeline_ctx, pipeline_req, query_ctx, true).await?;
            req.merge(row_req);
        }

        Ok(req)
    }
}

#[cfg(test)]
mod tests {

    use api::prom_store::remote::{Histogram, Label, Sample, TimeSeries, WriteRequest};
    use api::v1::value::ValueData;
    use bytes::Bytes;
    use prost::Message;

    use super::*;

    #[test]
    fn test_exemplar_decoder_shares_series_data_before_row_expansion() {
        let metric = "m".repeat(64 * 1024);
        let label = "x".repeat(64 * 1024);
        let count = 128;
        let wire = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: metric.clone(),
                    },
                    Label {
                        name: "host".into(),
                        value: label.clone(),
                    },
                ],
                exemplars: vec![Exemplar::default(); count],
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        assert!(wire.len() < 256 * 1024);
        let mut decoder = PromWriteRequest::default();
        decoder
            .decode(
                wire,
                PromValidationMode::Strict,
                true,
                &mut PromSeriesProcessor::default_processor(),
            )
            .unwrap();
        let requests = std::mem::take(&mut decoder.table_data.exemplars);
        drop(decoder);

        let observations = &requests[&None];
        assert_eq!(observations.len(), count);
        let first = &observations[0];
        for observation in observations {
            assert_eq!(&*observation.metric, metric.as_str());
            assert_eq!(observation.series_labels["host"], label);
            // Decoding retains one copy of series strings regardless of exemplar count.
            assert_eq!(observation.metric.as_ptr(), first.metric.as_ptr());
            assert_eq!(
                observation.series_labels["host"].as_ptr(),
                first.series_labels["host"].as_ptr()
            );
        }
        assert!(
            crate::exemplar::estimated_row_bytes(requests.values().map(Vec::as_slice)).unwrap()
                >= count * (metric.len() + label.len())
        );
    }

    #[test]
    fn test_exemplar_decoder_preserves_data_across_requests() {
        let valid = Exemplar {
            timestamp: -1,
            value: 0.5,
            labels: vec![Label {
                name: "traceID".into(),
                value: "abc".into(),
            }],
        };
        let series = TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "metric".into(),
                },
                Label {
                    name: "job".into(),
                    value: String::new(),
                },
            ],
            exemplars: vec![valid.clone()],
            ..Default::default()
        };
        let encode = |series| {
            WriteRequest {
                timeseries: vec![series],
                ..Default::default()
            }
            .encode_to_vec()
        };
        let sample = Sample {
            timestamp: 2,
            value: 1.0,
        };
        let mut decoder = PromWriteRequest::default();
        let mut processor = PromSeriesProcessor::default_processor();
        for invalid in [
            Exemplar {
                labels: vec![valid.labels[0].clone(); 2],
                ..valid.clone()
            },
            Exemplar {
                labels: vec![Label {
                    name: "traceID".into(),
                    value: "x".repeat(128),
                }],
                ..valid.clone()
            },
            Exemplar {
                timestamp: i64::MAX,
                ..valid.clone()
            },
        ] {
            for (exemplars, samples, expected) in [
                (vec![valid.clone()], vec![], 1),
                (vec![invalid.clone()], vec![], 0),
                (
                    vec![invalid.clone(), valid.clone(), invalid, valid.clone()],
                    vec![sample],
                    2,
                ),
            ] {
                let sample_count = samples.len();
                decoder
                    .decode(
                        encode(TimeSeries {
                            exemplars,
                            samples,
                            ..series.clone()
                        }),
                        PromValidationMode::Strict,
                        true,
                        &mut processor,
                    )
                    .unwrap();
                let observations = decoder
                    .table_data
                    .exemplars
                    .get(&None)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                assert_eq!(observations.len(), expected);
                for observation in observations {
                    assert_eq!(observation.timestamp, -1_000_000);
                    assert_eq!(observation.value, 0.5);
                    assert!(!observation.series_labels.contains_key("job"));
                    assert_eq!(observation.labels["traceID"], "abc");
                }
                assert_eq!(
                    decoder
                        .as_row_insert_requests()
                        .all_req()
                        .map(|r| r.rows.unwrap().rows.len())
                        .sum::<usize>(),
                    sample_count
                );
            }
            for name in ["__name__", "job"] {
                let mut invalid = series.clone();
                invalid.labels.extend([
                    Label {
                        name: name.into(),
                        value: "a".into(),
                    },
                    Label {
                        name: name.into(),
                        value: "b".into(),
                    },
                ]);
                assert!(
                    decoder
                        .decode(
                            encode(invalid),
                            PromValidationMode::Strict,
                            true,
                            &mut processor
                        )
                        .is_err()
                );
            }
            // A pooled decoder must not leak rejected exemplars into its next request.
            decoder
                .decode(
                    encode(TimeSeries {
                        samples: vec![sample],
                        exemplars: vec![],
                        ..series.clone()
                    }),
                    PromValidationMode::Strict,
                    true,
                    &mut processor,
                )
                .unwrap();
            assert!(decoder.table_data.exemplars.is_empty());
            assert_eq!(decoder.as_row_insert_requests().all_req().count(), 1);
        }
        processor.use_pipeline = true;
        assert!(
            decoder
                .decode(
                    encode(series),
                    PromValidationMode::Strict,
                    true,
                    &mut processor
                )
                .unwrap_err()
                .to_string()
                .contains("pipelines with exemplars")
        );
    }

    #[test]
    fn test_pipeline_decode_keeps_nan_samples() {
        let request = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".to_string(),
                        value: "nan_metric".to_string(),
                    },
                    Label {
                        name: "host".to_string(),
                        value: "host1".to_string(),
                    },
                ],
                samples: vec![
                    Sample {
                        value: 1.0,
                        timestamp: 1000,
                    },
                    Sample {
                        value: f64::NAN,
                        timestamp: 2000,
                    },
                    Sample {
                        value: f64::from_bits(0x7ff0_0000_0000_0002),
                        timestamp: 3000,
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut processor = PromSeriesProcessor::default_processor();
        processor.use_pipeline = true;

        PromWriteRequest::default()
            .decode(
                request.encode_to_vec(),
                PromValidationMode::Strict,
                false,
                &mut processor,
            )
            .unwrap();

        let pipeline_maps = processor.table_values.remove("nan_metric").unwrap();
        assert_eq!(pipeline_maps.len(), 3);

        let pipeline_def = PipelineDefinition::GreptimeIdentityPipeline(None);
        let pipeline_params = GreptimePipelineParams::default();
        let pipeline_ctx = PipelineContext::new(
            &pipeline_def,
            &pipeline_params,
            session::context::Channel::Prometheus,
        );
        let rows = pipeline::identity_pipeline(pipeline_maps, None, &pipeline_ctx).unwrap();
        let rows = rows.into_values().next().unwrap();
        let value_index = rows
            .schema
            .iter()
            .position(|column| column.column_name == greptime_value())
            .unwrap();
        let values = rows
            .rows
            .iter()
            .map(|row| match &row.values[value_index].value_data {
                Some(ValueData::F64Value(value)) => *value,
                value => panic!("unexpected greptime_value: {value:?}"),
            })
            .collect::<Vec<_>>();

        assert_eq!(values[0].to_bits(), 1.0f64.to_bits());
        assert_eq!(values[1].to_bits(), f64::NAN.to_bits());
        assert_eq!(values[2].to_bits(), 0x7ff0_0000_0000_0002);
    }

    #[test]
    fn test_exemplar_field_requires_length_delimited_wire_type() {
        for store_exemplars in [false, true] {
            let mut series = PromTimeSeries::default();
            let mut value = [0].as_slice();
            let error = series
                .merge_field(
                    3,
                    WireType::Varint,
                    &mut value,
                    PromValidationMode::Strict,
                    store_exemplars,
                )
                .unwrap_err();
            assert!(error.to_string().contains("expected LengthDelimited"));
            assert_eq!(series.dropped_exemplars, 0);
        }
    }

    #[test]
    fn test_exemplar_decoder_skips_exemplars_when_storage_disabled() {
        if crate::metrics::isolate_process_global_counter_test(
            module_path!(),
            "test_exemplar_decoder_skips_exemplars_when_storage_disabled",
        ) {
            return;
        }
        let dropped = crate::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["prometheus_v1"]);
        let exemplar = Exemplar {
            timestamp: 100,
            value: 0.5,
            labels: vec![Label {
                name: "traceID".into(),
                value: "abc".into(),
            }],
        };
        let sample = Sample {
            timestamp: 200,
            value: 1.0,
        };
        let series = TimeSeries {
            labels: vec![Label {
                name: "__name__".into(),
                value: "metric".into(),
            }],
            samples: vec![sample],
            exemplars: vec![exemplar.clone(), exemplar],
            ..Default::default()
        };
        let wire = WriteRequest {
            timeseries: vec![series.clone()],
            ..Default::default()
        }
        .encode_to_vec();

        let mut decoder = PromWriteRequest::default();
        let mut processor = PromSeriesProcessor::default_processor();
        for use_pipeline in [false, true] {
            processor.use_pipeline = use_pipeline;
            let before = dropped.get();
            decoder
                .decode(
                    wire.clone(),
                    PromValidationMode::Strict,
                    false,
                    &mut processor,
                )
                .unwrap();
            assert!(decoder.table_data.exemplars.is_empty());
            assert_eq!(dropped.get() - before, 2);
            if use_pipeline {
                assert_eq!(processor.table_values.len(), 1);
                processor.table_values.clear();
            } else {
                assert_eq!(
                    decoder
                        .as_row_insert_requests()
                        .all_req()
                        .map(|r| r.rows.unwrap().rows.len())
                        .sum::<usize>(),
                    1
                );
            }
        }
        processor.use_pipeline = false;

        // A failing decode must not emit dropped exemplar counts from an earlier series.
        let failing = WriteRequest {
            timeseries: vec![
                series,
                TimeSeries {
                    labels: vec![
                        Label {
                            name: "__name__".into(),
                            value: "bad".into(),
                        },
                        Label {
                            name: "__name__".into(),
                            value: "dup".into(),
                        },
                    ],
                    samples: vec![sample],
                    ..Default::default()
                },
            ],
            ..Default::default()
        }
        .encode_to_vec();
        let before = dropped.get();
        assert!(
            decoder
                .decode(failing, PromValidationMode::Strict, false, &mut processor)
                .is_err()
        );
        assert_eq!(dropped.get() - before, 0);
    }

    #[test]
    fn test_decode_rejects_remote_write_v1_native_histograms() {
        for samples in [
            Vec::new(),
            vec![Sample {
                value: 1.0,
                timestamp: 1000,
            }],
        ] {
            let request = WriteRequest {
                timeseries: vec![TimeSeries {
                    samples,
                    histograms: vec![Histogram::default()],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let mut processor = PromSeriesProcessor::default_processor();
            let mut write_request = PromWriteRequest::default();
            let error = write_request
                .decode(
                    request.encode_to_vec(),
                    PromValidationMode::Strict,
                    false,
                    &mut processor,
                )
                .unwrap_err();

            assert!(error.to_string().contains(
                "remote write v1 native histogram ingestion is unsupported; use remote write v2"
            ));
            assert_eq!(
                write_request.as_row_insert_requests().ref_all_req().count(),
                0
            );
        }
    }

    #[test]
    fn test_decode_rejects_repeated_label_names() {
        let label = |name: &str, value: &str| Label {
            name: name.to_string(),
            value: value.to_string(),
        };
        for labels in [
            vec![label("__name__", "metric_a"), label("__name__", "metric_b")],
            vec![
                label("__name__", "metric"),
                label("host", "a"),
                label("host", "b"),
            ],
            vec![
                label("__name__", "metric"),
                label("host", ""),
                label("host", "b"),
            ],
        ] {
            let request = WriteRequest {
                timeseries: vec![TimeSeries {
                    labels,
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: 1000,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let mut processor = PromSeriesProcessor::default_processor();
            let error = PromWriteRequest::default()
                .decode(
                    request.encode_to_vec(),
                    PromValidationMode::Strict,
                    false,
                    &mut processor,
                )
                .unwrap_err();
            assert!(
                error.to_string().contains("repeated label names"),
                "{error}"
            );
        }
    }

    #[test]
    fn test_decode_rejects_reserved_label_names() {
        for (name, value, use_pipeline) in [
            (greptime_value(), "a", false),
            (greptime_timestamp(), "a", false),
            (greptime_value(), "", false),
            (greptime_timestamp(), "", false),
            (greptime_value(), "a", true),
            (greptime_timestamp(), "a", true),
        ] {
            let request = WriteRequest {
                timeseries: vec![TimeSeries {
                    labels: vec![
                        Label {
                            name: "__name__".to_string(),
                            value: "metric".to_string(),
                        },
                        Label {
                            name: name.to_string(),
                            value: value.to_string(),
                        },
                    ],
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: 1000,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let mut processor = PromSeriesProcessor::default_processor();
            processor.use_pipeline = use_pipeline;
            let error = PromWriteRequest::default()
                .decode(
                    request.encode_to_vec(),
                    PromValidationMode::Strict,
                    false,
                    &mut processor,
                )
                .unwrap_err();
            assert!(error.to_string().contains("reserved column"), "{error}");
            assert!(processor.table_values.is_empty());
        }
    }

    #[test]
    fn test_decode_pipeline_skips_empty_label_values() {
        let label = |name: &str, value: &str| Label {
            name: name.to_string(),
            value: value.to_string(),
        };
        let request = |labels: Vec<Label>| WriteRequest {
            timeseries: vec![TimeSeries {
                labels,
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: 1000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut processor = PromSeriesProcessor::default_processor();
        processor.use_pipeline = true;
        PromWriteRequest::default()
            .decode(
                request(vec![
                    label("__name__", "metric"),
                    label("job", ""),
                    label("host", "a"),
                ])
                .encode_to_vec(),
                PromValidationMode::Strict,
                false,
                &mut processor,
            )
            .unwrap();

        let values = &processor.table_values["metric"];
        assert_eq!(values.len(), 1);
        let VrlValue::Object(map) = &values[0] else {
            panic!("expected pipeline object");
        };
        assert!(!map.contains_key("job"));
        assert_eq!(
            map.get("host"),
            Some(&VrlValue::Bytes(Bytes::from_static(b"a")))
        );

        let error = PromWriteRequest::default()
            .decode(
                request(vec![label("__name__", "metric"), label("bad-name", "")]).encode_to_vec(),
                PromValidationMode::Strict,
                false,
                &mut processor,
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("invalid prometheus label name"),
            "{error}"
        );
    }

    #[test]
    fn test_decode_clears_state_after_error() {
        let label = |name: &str, value: &str| Label {
            name: name.to_string(),
            value: value.to_string(),
        };
        let sample = Sample {
            value: 1.0,
            timestamp: 1000,
        };
        let failed_request = WriteRequest {
            timeseries: vec![
                TimeSeries {
                    labels: vec![
                        label("__name__", "stale_metric"),
                        label("stale_label", "stale_value"),
                    ],
                    samples: vec![sample],
                    ..Default::default()
                },
                TimeSeries {
                    labels: vec![
                        label("__name__", "rejected_metric"),
                        label("rejected_label", "rejected_value"),
                        label("__schema__", "rejected_schema"),
                        label("x_greptime_physical_table", "rejected_physical_table"),
                    ],
                    samples: vec![sample],
                    histograms: vec![Histogram::default()],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let successful_request = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    label("__name__", "fresh_metric"),
                    label("fresh_label", "fresh_value"),
                ],
                samples: vec![sample],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut processor = PromSeriesProcessor::default_processor();
        let mut write_request = PromWriteRequest::default();

        write_request
            .decode(
                failed_request.encode_to_vec(),
                PromValidationMode::Strict,
                false,
                &mut processor,
            )
            .unwrap_err();
        write_request
            .decode(
                successful_request.encode_to_vec(),
                PromValidationMode::Strict,
                false,
                &mut processor,
            )
            .unwrap();

        assert_eq!(write_request.table_data.tables.len(), 1);
        let (prom_ctx, tables) = write_request.table_data.tables.iter().next().unwrap();
        assert_eq!(prom_ctx.schema, None);
        assert_eq!(prom_ctx.physical_table, None);
        assert_eq!(tables.len(), 1);
        assert!(tables.contains_key("fresh_metric"));

        let requests = write_request
            .as_row_insert_requests()
            .all_req()
            .collect::<Vec<_>>();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].table_name, "fresh_metric");
        let rows = requests[0].rows.as_ref().unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(
            rows.schema
                .iter()
                .map(|column| column.column_name.as_str())
                .collect::<Vec<_>>(),
            vec![greptime_timestamp(), greptime_value(), "fresh_label"]
        );
    }

    #[test]
    fn test_decode_string_strict_mode_valid_utf8() {
        let valid_utf8 = Bytes::from("hello world");
        let result = PromValidationMode::Strict.decode_string(&valid_utf8);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "hello world");
    }

    #[test]
    fn test_decode_string_all_modes_ascii() {
        let ascii = Bytes::from("simple_ascii_123");
        let strict_result = PromValidationMode::Strict.decode_string(&ascii).unwrap();
        let lossy_result = PromValidationMode::Lossy.decode_string(&ascii).unwrap();
        let unchecked_result = PromValidationMode::Unchecked.decode_string(&ascii).unwrap();
        assert_eq!(strict_result, "simple_ascii_123");
        assert_eq!(lossy_result, "simple_ascii_123");
        assert_eq!(unchecked_result, "simple_ascii_123");
    }

    #[test]
    fn test_decode_string_unchecked_replaces_invalid_utf8() {
        let invalid = Bytes::from_static(b"a\xffb");
        let result = PromValidationMode::Unchecked
            .decode_string(&invalid)
            .unwrap();
        assert_eq!(result, "a\u{FFFD}b");
    }
}
