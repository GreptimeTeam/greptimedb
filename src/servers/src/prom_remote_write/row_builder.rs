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

use api::prom_store::remote::Sample;
use api::v1::helper::{field_column_schema, time_index_column_schema};
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, ColumnSchema, Row, RowInsertRequest, Rows, SemanticType, Value};
use common_query::prelude::{greptime_timestamp, greptime_value};
use pipeline::{ContextOpt, ContextReq};
use prost::DecodeError;

use crate::prom_remote_write::PromValidationMode;
use crate::prom_remote_write::types::PromLabel;
use crate::prom_remote_write::validation::validate_label_name;
use crate::repeated_field::Clear;

#[derive(Debug, Default, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct PromCtx {
    pub schema: Option<String>,
    pub physical_table: Option<String>,
}

impl From<PromCtx> for ContextOpt {
    fn from(prom_ctx: PromCtx) -> Self {
        let mut opt = ContextOpt::default();
        if let Some(schema) = prom_ctx.schema {
            opt.set_schema(schema);
        }
        if let Some(physical_table) = prom_ctx.physical_table {
            opt.set_physical_table(physical_table);
        }
        opt
    }
}

#[derive(Default, Debug)]
pub struct TablesBuilder<'a> {
    pub tables: HashMap<PromCtx, HashMap<String, TableBuilder<'a>>>,
    pub(crate) raw_data: Vec<u8>,
    pub(crate) exemplars: crate::exemplar::ExemplarRequests,
}

impl<'a> Clear for TablesBuilder<'a> {
    fn clear(&mut self) {
        self.tables.clear();
        self.raw_data.clear();
        self.exemplars.clear();
    }
}

impl<'a> TablesBuilder<'a> {
    pub(crate) fn get_or_create_table_builder(
        &mut self,
        prom_ctx: PromCtx,
        table_name: String,
        label_num: usize,
        row_num: usize,
    ) -> &mut TableBuilder<'a> {
        self.tables
            .entry(prom_ctx)
            .or_default()
            .entry(table_name)
            .or_insert_with(|| TableBuilder::with_capacity(label_num + 2, row_num))
    }

    pub(crate) fn as_insert_requests(&mut self) -> ContextReq {
        self.tables
            .drain()
            .map(|(prom, mut tables)| {
                let opt = ContextOpt::from(prom);
                let mut ctx_req = ContextReq::default();
                let reqs = tables
                    .drain()
                    .map(|(table_name, mut table)| table.as_row_insert_request(table_name));
                ctx_req.add_rows(opt, reqs);

                ctx_req
            })
            .fold(ContextReq::default(), |mut req, reqs| {
                req.merge(reqs);
                req
            })
    }

    pub(crate) fn set_raw_data(&mut self, buf: Vec<u8>) {
        self.raw_data = buf;
    }
}

#[derive(Debug)]
pub struct TableBuilder<'a> {
    schema: Vec<ColumnSchema>,
    rows: Vec<Row>,
    col_indexes: HashMap<&'a [u8], usize>,
}

impl<'a> Default for TableBuilder<'a> {
    fn default() -> Self {
        Self::with_capacity(2, 0)
    }
}

impl<'a> TableBuilder<'a> {
    pub(crate) fn with_capacity(cols: usize, rows: usize) -> Self {
        let mut col_indexes = HashMap::with_capacity_and_hasher(cols, Default::default());
        col_indexes.insert(greptime_timestamp().as_bytes(), 0);
        col_indexes.insert(greptime_value().as_bytes(), 1);

        let mut schema = Vec::with_capacity(cols);
        schema.push(time_index_column_schema(
            greptime_timestamp(),
            ColumnDataType::TimestampMillisecond,
        ));
        schema.push(field_column_schema(
            greptime_value(),
            ColumnDataType::Float64,
        ));

        Self {
            schema,
            rows: Vec::with_capacity(rows),
            col_indexes,
        }
    }

    pub(crate) fn add_labels_and_samples(
        &mut self,
        labels: &[PromLabel],
        samples: &[Sample],
        prom_validation_mode: PromValidationMode,
    ) -> Result<(), DecodeError> {
        let mut row = vec![Value { value_data: None }; self.col_indexes.len()];

        for PromLabel { name, value } in labels {
            if !validate_label_name(name) {
                return Err(DecodeError::new(format!(
                    "Invalid label name: `{}`",
                    String::from_utf8_lossy(name)
                )));
            }
            let raw_tag_name = *name;
            let tag_value = Some(ValueData::StringValue(
                prom_validation_mode.decode_string(value)?,
            ));
            let tag_num = self.col_indexes.len();

            if let Some(&index) = self.col_indexes.get(raw_tag_name) {
                if index < 2 {
                    return Err(DecodeError::new(format!(
                        "Label `{}` conflicts with a reserved column",
                        String::from_utf8_lossy(raw_tag_name)
                    )));
                }
                row[index].value_data = tag_value;
                continue;
            }

            let tag_name = unsafe { std::str::from_utf8_unchecked(raw_tag_name) };
            self.schema.push(ColumnSchema {
                column_name: tag_name.to_owned(),
                datatype: ColumnDataType::String as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            });
            self.col_indexes.insert(raw_tag_name, tag_num);

            row.push(Value {
                value_data: tag_value,
            });
        }

        let Some((last_sample, preceding_samples)) = samples.split_last() else {
            return Ok(());
        };

        for sample in preceding_samples {
            row[0].value_data = Some(ValueData::TimestampMillisecondValue(sample.timestamp));
            row[1].value_data = Some(ValueData::F64Value(sample.value));
            self.rows.push(Row {
                values: row.clone(),
            });
        }

        row[0].value_data = Some(ValueData::TimestampMillisecondValue(last_sample.timestamp));
        row[1].value_data = Some(ValueData::F64Value(last_sample.value));
        self.rows.push(Row { values: row });

        Ok(())
    }

    pub fn as_row_insert_request(&mut self, table_name: String) -> RowInsertRequest {
        let mut rows = std::mem::take(&mut self.rows);
        let schema = std::mem::take(&mut self.schema);
        let col_num = schema.len();
        for row in &mut rows {
            if row.values.len() < col_num {
                row.values.resize(col_num, Value { value_data: None });
            }
        }

        RowInsertRequest {
            table_name,
            rows: Some(Rows { schema, rows }),
        }
    }

    pub fn tags(&self) -> impl Iterator<Item = &String> {
        self.schema
            .iter()
            .filter(|v| v.semantic_type == SemanticType::Tag as i32)
            .map(|c| &c.column_name)
    }
}

#[cfg(test)]
mod tests {
    use api::prom_store::remote::Sample;
    use prost::DecodeError;

    use super::*;

    fn assert_sample(row: &Row, timestamp: i64, value: f64) {
        assert_eq!(
            Some(&ValueData::TimestampMillisecondValue(timestamp)),
            row.values[0].value_data.as_ref()
        );
        assert_eq!(
            Some(&ValueData::F64Value(value)),
            row.values[1].value_data.as_ref()
        );
    }

    #[test]
    fn test_add_labels_and_samples() {
        let mut builder = TableBuilder::default();
        builder
            .add_labels_and_samples(
                &[PromLabel {
                    name: b"tag0",
                    value: b"v0",
                }],
                &[],
                PromValidationMode::Strict,
            )
            .unwrap();
        assert!(builder.rows.is_empty());

        builder
            .add_labels_and_samples(
                &[PromLabel {
                    name: b"tag0",
                    value: b"v0",
                }],
                &[Sample {
                    value: 1.0,
                    timestamp: 1,
                }],
                PromValidationMode::Strict,
            )
            .unwrap();

        builder
            .add_labels_and_samples(
                &[
                    PromLabel {
                        name: b"tag0",
                        value: b"v1",
                    },
                    PromLabel {
                        name: b"tag1",
                        value: b"v2",
                    },
                ],
                &[
                    Sample {
                        value: 2.0,
                        timestamp: 2,
                    },
                    Sample {
                        value: 3.0,
                        timestamp: 3,
                    },
                ],
                PromValidationMode::Strict,
            )
            .unwrap();

        let request = builder.as_row_insert_request("test".to_string());
        let rows = request.rows.unwrap().rows;
        assert_eq!(3, rows.len());
        assert!(rows.iter().all(|row| row.values.len() == 4));

        assert_sample(&rows[0], 1, 1.0);
        assert_eq!(
            Some(&ValueData::StringValue("v0".to_string())),
            rows[0].values[2].value_data.as_ref()
        );
        assert!(rows[0].values[3].value_data.is_none());

        assert_sample(&rows[1], 2, 2.0);
        assert_sample(&rows[2], 3, 3.0);
        for row in &rows[1..] {
            assert_eq!(
                Some(&ValueData::StringValue("v1".to_string())),
                row.values[2].value_data.as_ref()
            );
            assert_eq!(
                Some(&ValueData::StringValue("v2".to_string())),
                row.values[3].value_data.as_ref()
            );
        }
    }

    #[test]
    fn test_rejects_reserved_label_names() {
        let sample = [Sample {
            value: 1.0,
            timestamp: 1,
        }];
        for labels in [
            vec![PromLabel {
                name: greptime_value().as_bytes(),
                value: b"a",
            }],
            vec![PromLabel {
                name: greptime_timestamp().as_bytes(),
                value: b"a",
            }],
        ] {
            let mut builder = TableBuilder::default();
            let error = builder
                .add_labels_and_samples(&labels, &sample, PromValidationMode::Strict)
                .unwrap_err();
            assert!(error.to_string().contains("reserved column"), "{error}");
        }
    }

    #[test]
    fn test_table_builder() {
        let mut builder = TableBuilder::default();
        let _ = builder.add_labels_and_samples(
            &[
                PromLabel {
                    name: b"tag0",
                    value: b"v0",
                },
                PromLabel {
                    name: b"tag1",
                    value: b"v1",
                },
            ],
            &[Sample {
                value: 0.0,
                timestamp: 0,
            }],
            PromValidationMode::Strict,
        );

        let _ = builder.add_labels_and_samples(
            &[
                PromLabel {
                    name: b"tag0",
                    value: b"v0",
                },
                PromLabel {
                    name: b"tag2",
                    value: b"v2",
                },
            ],
            &[Sample {
                value: 0.1,
                timestamp: 1,
            }],
            PromValidationMode::Strict,
        );

        let request = builder.as_row_insert_request("test".to_string());
        let rows = request.rows.unwrap().rows;
        assert_eq!(2, rows.len());

        let invalid_utf8_bytes = &[0xFF, 0xFF, 0xFF];
        let res = builder.add_labels_and_samples(
            &[PromLabel {
                name: b"tag0",
                value: invalid_utf8_bytes,
            }],
            &[Sample {
                value: 0.1,
                timestamp: 1,
            }],
            PromValidationMode::Strict,
        );
        assert_eq!(res, Err(DecodeError::new("invalid utf-8")));
    }
}
