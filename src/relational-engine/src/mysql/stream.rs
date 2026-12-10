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

//! Streams rows from a remote MySQL table into record batches.

use common_error::ext::BoxedError;
use common_recordbatch::error::{Error as RecordBatchError, Result as RecordBatchResult};
use common_recordbatch::{RecordBatch, RecordBatchStreamWrapper, SendableRecordBatchStream};
use datatypes::prelude::{ConcreteDataType, MutableVector, Value};
use datatypes::schema::{ColumnSchema, SchemaRef};
use mysql_async::prelude::Queryable;
use snafu::{GenerateImplicitData, IntoError, Location, ResultExt};

use crate::error::{DecodeRowSnafu, Error, FetchRowsSnafu};

use crate::mysql::connection::{
    CONNECT_TIMEOUT, QUERY_TIMEOUT, box_foreign_error, box_timeout_error,
};
use crate::mysql::{convert, decode};

const ROWS_PER_BATCH: usize = 8192;
const BYTES_PER_BATCH: usize = 8 * 1024 * 1024;

pub(crate) fn create_stream(
    opts: mysql_async::Opts,
    connection: String,
    remote_table: String,
    sql: String,
    params: Vec<mysql_async::Value>,
    schema: SchemaRef,
    scan_to_remote: Vec<Option<usize>>,
) -> SendableRecordBatchStream {
    let wrapper_schema = schema.clone();
    let column_schemas = schema.column_schemas().to_vec();

    let stream = async_stream::try_stream! {
        let mut conn = match tokio::time::timeout(CONNECT_TIMEOUT, mysql_async::Conn::new(opts)).await {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) => Err(external(Error::ConnectRemote {
                redacted_connection: table::requests::redact_connection(&connection),
                source: box_foreign_error(e, &connection),
                location: Location::generate(),
            }))?,
            Err(_) => Err(external(Error::ConnectRemote {
                redacted_connection: table::requests::redact_connection(&connection),
                source: box_timeout_error("connecting to the remote database", CONNECT_TIMEOUT),
                location: Location::generate(),
            }))?,
        };

        match tokio::time::timeout(
            QUERY_TIMEOUT,
            conn.exec_drop("SET SESSION time_zone = '+00:00'", ()),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => Err(external(
                FetchRowsSnafu {
                    remote_table: remote_table.clone(),
                }
                .into_error(box_foreign_error(e, &connection)),
            ))?,
            Err(_) => Err(external(
                FetchRowsSnafu {
                    remote_table: remote_table.clone(),
                }
                .into_error(box_timeout_error("setting the session time zone", QUERY_TIMEOUT)),
            ))?,
        }

        // Empty parameters keep the text protocol (and its current behavior);
        // non-empty parameters switch to a prepared statement over the binary
        // protocol.
        let exec = if params.is_empty() {
            conn.exec_iter(sql.as_str(), ())
        } else {
            conn.exec_iter(sql.as_str(), mysql_async::Params::from(params))
        };
        let mut result = match tokio::time::timeout(QUERY_TIMEOUT, exec).await {
            Ok(Ok(result)) => result,
            Ok(Err(e)) => Err(external(
                FetchRowsSnafu {
                    remote_table: remote_table.clone(),
                }
                .into_error(box_foreign_error(e, &connection)),
            ))?,
            Err(_) => Err(external(
                FetchRowsSnafu {
                    remote_table: remote_table.clone(),
                }
                .into_error(box_timeout_error("querying the remote database", QUERY_TIMEOUT)),
            ))?,
        };

        validate_remote_columns(result.columns_ref(), &column_schemas, &scan_to_remote)
            .map_err(external)?;

        let mut builder = BatchBuilder::new(schema, column_schemas, scan_to_remote);

        loop {
            let row = match result.next().await {
                Ok(Some(row)) => row,
                Ok(None) => break,
                Err(e) => Err(external(
                    FetchRowsSnafu {
                        remote_table: remote_table.clone(),
                    }
                    .into_error(box_foreign_error(e, &connection)),
                ))?,
            };
            if let Some(batch) = builder.push_row(&row)? {
                yield batch;
            }
        }

        if let Some(batch) = builder.finish()? {
            yield batch;
        }
    };

    let stream = Box::pin(stream);
    Box::pin(RecordBatchStreamWrapper::new(wrapper_schema, stream))
}

fn external(error: Error) -> RecordBatchError {
    RecordBatchError::External {
        source: BoxedError::new(error),
        location: Location::generate(),
    }
}

fn validate_remote_columns(
    columns: &[mysql_async::Column],
    column_schemas: &[ColumnSchema],
    scan_to_remote: &[Option<usize>],
) -> crate::error::Result<()> {
    for (i, remote) in scan_to_remote.iter().enumerate() {
        let Some(idx) = remote else { continue };
        let column_schema = &column_schemas[i];
        let column = columns.get(*idx).ok_or_else(|| {
            DecodeRowSnafu {
                column: column_schema.name.clone(),
                reason: format!("remote result is missing column index {idx}"),
            }
            .build()
        })?;
        convert::validate_column(column, &column_schema.data_type, &column_schema.name)?;
    }
    Ok(())
}

struct BatchBuilder {
    schema: SchemaRef,
    column_schemas: Vec<ColumnSchema>,
    scan_to_remote: Vec<Option<usize>>,
    mutable_vectors: Vec<Option<Box<dyn MutableVector>>>,
    num_rows: usize,
    num_bytes: usize,
}

impl BatchBuilder {
    fn new(
        schema: SchemaRef,
        column_schemas: Vec<ColumnSchema>,
        scan_to_remote: Vec<Option<usize>>,
    ) -> Self {
        let mutable_vectors = column_schemas
            .iter()
            .zip(&scan_to_remote)
            .map(|(col, remote)| {
                remote
                    .is_some()
                    .then(|| col.create_mutable_vector(ROWS_PER_BATCH))
            })
            .collect();
        Self {
            schema,
            column_schemas,
            scan_to_remote,
            mutable_vectors,
            num_rows: 0,
            num_bytes: 0,
        }
    }

    fn push_row(&mut self, row: &mysql_async::Row) -> RecordBatchResult<Option<RecordBatch>> {
        for (i, column_schema) in self.column_schemas.iter().enumerate() {
            let Some(remote_idx) = self.scan_to_remote[i] else {
                continue;
            };
            let vector = self.mutable_vectors[i].as_mut().unwrap();
            match row.as_ref(remote_idx) {
                None => {
                    return Err(external(
                        DecodeRowSnafu {
                            column: column_schema.name.clone(),
                            reason: format!("remote row is missing column index {remote_idx}"),
                        }
                        .build(),
                    ));
                }
                Some(mysql_async::Value::NULL) => {
                    if !column_schema.is_nullable() {
                        return Err(external(
                            DecodeRowSnafu {
                                column: column_schema.name.clone(),
                                reason: "non-nullable column received NULL from the remote table"
                                    .to_string(),
                            }
                            .build(),
                        ));
                    }
                    self.num_bytes += estimated_size(&column_schema.data_type, None);
                    vector.push_null();
                }
                Some(value) => {
                    let decoded =
                        decode::decode_value(value, &column_schema.data_type, &column_schema.name)
                            .map_err(external)?;
                    self.num_bytes += estimated_size(&column_schema.data_type, Some(&decoded));
                    let value_ref = decoded.as_value_ref();
                    vector.try_push_value_ref(&value_ref).map_err(|e| {
                        external(
                            DecodeRowSnafu {
                                column: column_schema.name.clone(),
                                reason: e.to_string(),
                            }
                            .build(),
                        )
                    })?;
                }
            }
        }

        self.num_rows += 1;
        if self.num_rows >= ROWS_PER_BATCH || self.num_bytes >= BYTES_PER_BATCH {
            return Ok(Some(self.flush()?));
        }
        Ok(None)
    }

    fn flush(&mut self) -> RecordBatchResult<RecordBatch> {
        let mut columns = Vec::with_capacity(self.column_schemas.len());
        for (i, column_schema) in self.column_schemas.iter().enumerate() {
            let vector = match self.mutable_vectors[i].as_mut() {
                Some(vector) => vector.to_vector(),
                None => column_schema
                    .create_default_vector(self.num_rows)
                    .context(common_recordbatch::error::DataTypesSnafu)?
                    .ok_or_else(|| {
                        common_recordbatch::error::CreateRecordBatchesSnafu {
                            reason: format!(
                                "synthetic column `{}` has no default constraint",
                                column_schema.name
                            ),
                        }
                        .build()
                    })?,
            };
            columns.push(vector);
        }

        let batch = if columns.is_empty() {
            RecordBatch::new_with_count(self.schema.clone(), self.num_rows)?
        } else {
            RecordBatch::new(self.schema.clone(), columns)?
        };

        for (i, remote) in self.scan_to_remote.iter().enumerate() {
            if remote.is_some() {
                self.mutable_vectors[i] =
                    Some(self.column_schemas[i].create_mutable_vector(ROWS_PER_BATCH));
            }
        }
        self.num_rows = 0;
        self.num_bytes = 0;

        Ok(batch)
    }

    fn finish(&mut self) -> RecordBatchResult<Option<RecordBatch>> {
        if self.num_rows == 0 {
            return Ok(None);
        }
        Ok(Some(self.flush()?))
    }
}

fn estimated_size(data_type: &ConcreteDataType, value: Option<&Value>) -> usize {
    const VALIDITY_BIT: usize = 1;
    match fixed_width(data_type) {
        Some(width) => width + VALIDITY_BIT,
        None => match value {
            Some(Value::String(s)) => s.as_utf8().len() + VALIDITY_BIT,
            Some(Value::Binary(b)) => b.len() + VALIDITY_BIT,
            _ => VALIDITY_BIT,
        },
    }
}

fn fixed_width(data_type: &ConcreteDataType) -> Option<usize> {
    use ConcreteDataType::{
        Boolean, Date, Decimal128, Float32, Float64, Int8, Int16, Int32, Int64, Timestamp, UInt8,
        UInt16, UInt32, UInt64,
    };
    match data_type {
        Boolean(_) | Int8(_) | UInt8(_) => Some(1),
        Int16(_) | UInt16(_) => Some(2),
        Int32(_) | UInt32(_) | Float32(_) | Date(_) => Some(4),
        Int64(_) | UInt64(_) | Float64(_) | Timestamp(_) => Some(8),
        Decimal128(_) => Some(16),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datatypes::prelude::ConcreteDataType;

    #[test]
    fn test_fixed_width() {
        assert_eq!(fixed_width(&ConcreteDataType::boolean_datatype()), Some(1));
        assert_eq!(fixed_width(&ConcreteDataType::int32_datatype()), Some(4));
        assert_eq!(fixed_width(&ConcreteDataType::int64_datatype()), Some(8));
        assert_eq!(
            fixed_width(&ConcreteDataType::decimal128_datatype(10, 2)),
            Some(16)
        );
        assert_eq!(fixed_width(&ConcreteDataType::string_datatype()), None);
    }
}
