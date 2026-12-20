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

//! Shared write request primitives used by request partitioning and dispatch.

mod attribution;

use api::v1::region::{
    BulkInsertRequest, RegionRequest, bulk_insert_request, region_request::Body,
};
use common_meta::error::{Result, UnexpectedSnafu};
use datatypes::arrow::ipc;
use store_api::storage::RegionId;

pub use self::attribution::WriteAttribution;

/// Counts rows in row-based insert or delete [`RegionRequest`] entries and
/// Arrow IPC bulk inserts.
///
/// Each row-based entry contributes the number of rows it carries, and entries
/// without row data are skipped. Other requests return zero.
pub(crate) fn write_row_count(request: &RegionRequest) -> usize {
    match &request.body {
        Some(Body::Inserts(inserts)) => inserts
            .requests
            .iter()
            .filter_map(|request| request.rows.as_ref())
            .map(|rows| rows.rows.len())
            .sum(),
        Some(Body::Deletes(deletes)) => deletes
            .requests
            .iter()
            .filter_map(|request| request.rows.as_ref())
            .map(|rows| rows.rows.len())
            .sum(),
        // The record-batch header length is the payload's row count, so the payload is not decoded.
        // Bulk insert headers may be reused from incoming FlightData or re-encoded when partitioning
        // rewrites the batch. Unparsable and non-RecordBatch headers cannot produce a valid batch.
        // Arrow rejects negative lengths for batches with columns, but a zero-column batch may decode
        // with `usize::MAX` rows. Treat a negative header length as invalid for this best-effort row
        // count; downstream schema validation and missing-column handling remain the storage layer's
        // responsibility.
        Some(Body::BulkInsert(BulkInsertRequest {
            body: Some(bulk_insert_request::Body::ArrowIpc(data)),
            ..
        })) => ipc::root_as_message(&data.data_header)
            .ok()
            .and_then(|message| message.header_as_record_batch())
            .map_or(0, |batch| usize::try_from(batch.length()).unwrap_or(0)),
        _ => 0,
    }
}

/// Extracts the [`RegionId`] from a single-region [`RegionRequest`].
///
/// Supports single-entry insert and delete batches and bulk inserts. Insert and
/// delete batches with zero or multiple entries, and non-write requests, return
/// an error.
pub(crate) fn write_region_id(request: &RegionRequest) -> Result<RegionId> {
    let region_id = match &request.body {
        Some(Body::Inserts(inserts)) => match inserts.requests.as_slice() {
            [request] => Some(request.region_id),
            _ => None,
        },
        Some(Body::Deletes(deletes)) => match deletes.requests.as_slice() {
            [request] => Some(request.region_id),
            _ => None,
        },
        Some(Body::BulkInsert(bulk)) => Some(bulk.region_id),
        _ => None,
    };
    region_id.map(RegionId::from_u64).ok_or_else(|| {
        UnexpectedSnafu {
            err_msg: "Expected a single-region write request",
        }
        .build()
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::region::region_request::Body;
    use api::v1::region::{
        BulkInsertRequest, DeleteRequest, DeleteRequests, FlushRequest, InsertRequest,
        InsertRequests, bulk_insert_request,
    };
    use api::v1::{ArrowIpc, Row, Rows};
    use common_grpc::flight::{FlightDecoder, FlightEncoder, FlightMessage};
    use common_meta::error::Error;
    use datatypes::arrow::array::{DictionaryArray, Int32Array, StringArray, UInt32Array};
    use datatypes::arrow::datatypes::{DataType, Field, Schema};
    use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};

    use super::*;

    const TABLE_ID: u32 = 1024;

    fn region(number: u32) -> RegionId {
        RegionId::new(TABLE_ID, number)
    }

    fn insert_request(regions: &[RegionId]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests {
                requests: regions
                    .iter()
                    .map(|region_id| InsertRequest {
                        region_id: region_id.as_u64(),
                        ..Default::default()
                    })
                    .collect(),
            })),
        }
    }

    fn delete_request(regions: &[RegionId]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Deletes(DeleteRequests {
                requests: regions
                    .iter()
                    .map(|region_id| DeleteRequest {
                        region_id: region_id.as_u64(),
                        ..Default::default()
                    })
                    .collect(),
            })),
        }
    }

    fn bulk_request(region_id: RegionId) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::BulkInsert(BulkInsertRequest {
                region_id: region_id.as_u64(),
                ..Default::default()
            })),
        }
    }

    fn bulk_request_with_ipc(region_id: RegionId, rows: usize) -> RegionRequest {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![0; rows]))],
        )
        .unwrap();
        let (schema, data_header, payload) =
            common_grpc::flight::record_batch_to_ipc(batch).unwrap();
        RegionRequest {
            header: None,
            body: Some(Body::BulkInsert(BulkInsertRequest {
                region_id: region_id.as_u64(),
                body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                    schema,
                    data_header,
                    payload,
                })),
                ..Default::default()
            })),
        }
    }

    fn rows_with_count(count: usize) -> Rows {
        Rows {
            rows: (0..count).map(|_| Row::default()).collect(),
            ..Default::default()
        }
    }

    fn insert_request_with_rows(row_counts: &[usize]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests {
                requests: row_counts
                    .iter()
                    .enumerate()
                    .map(|(index, count)| InsertRequest {
                        region_id: region(index as u32 + 1).as_u64(),
                        rows: Some(rows_with_count(*count)),
                        ..Default::default()
                    })
                    .collect(),
            })),
        }
    }

    fn delete_request_with_rows(row_counts: &[usize]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Deletes(DeleteRequests {
                requests: row_counts
                    .iter()
                    .enumerate()
                    .map(|(index, count)| DeleteRequest {
                        region_id: region(index as u32 + 1).as_u64(),
                        rows: Some(rows_with_count(*count)),
                        ..Default::default()
                    })
                    .collect(),
            })),
        }
    }

    fn assert_write_region_id_error(request: &RegionRequest) {
        let error = write_region_id(request).unwrap_err();
        assert!(matches!(&error, Error::Unexpected { .. }));
        assert_eq!(
            error.to_string(),
            "Unexpected: Expected a single-region write request"
        );
    }

    #[test]
    fn test_write_region_id_extracts_insert_target() {
        assert_eq!(
            write_region_id(&insert_request(&[region(3)])).unwrap(),
            region(3)
        );
    }

    #[test]
    fn test_write_region_id_extracts_delete_target() {
        assert_eq!(
            write_region_id(&delete_request(&[region(4)])).unwrap(),
            region(4)
        );
    }

    #[test]
    fn test_write_region_id_extracts_bulk_insert_target() {
        assert_eq!(
            write_region_id(&bulk_request(region(5))).unwrap(),
            region(5)
        );
    }

    #[test]
    fn test_write_region_id_rejects_empty_batches() {
        for request in [insert_request(&[]), delete_request(&[])] {
            assert_write_region_id_error(&request);
        }
    }

    #[test]
    fn test_write_region_id_rejects_multiple_entries() {
        for request in [
            insert_request(&[region(1), region(2)]),
            delete_request(&[region(1), region(2)]),
            insert_request(&[region(1), region(1)]),
            delete_request(&[region(1), region(1)]),
        ] {
            assert_write_region_id_error(&request);
        }
    }

    #[test]
    fn test_write_region_id_rejects_non_write_requests() {
        let flush_request = RegionRequest {
            header: None,
            body: Some(Body::Flush(FlushRequest {
                region_id: region(1).as_u64(),
            })),
        };
        assert_write_region_id_error(&flush_request);

        let empty_request = RegionRequest {
            header: None,
            body: None,
        };
        assert_write_region_id_error(&empty_request);
    }

    #[test]
    fn test_write_row_count_sums_all_insert_entries() {
        assert_eq!(write_row_count(&insert_request_with_rows(&[2, 3])), 5);
    }

    #[test]
    fn test_write_row_count_sums_all_delete_entries() {
        assert_eq!(write_row_count(&delete_request_with_rows(&[4, 1])), 5);
    }

    #[test]
    fn test_write_row_count_is_zero_for_insert_without_rows() {
        assert_eq!(write_row_count(&insert_request(&[region(1), region(2)])), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_delete_without_rows() {
        assert_eq!(write_row_count(&delete_request(&[region(1), region(2)])), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_empty_rows() {
        assert_eq!(write_row_count(&insert_request_with_rows(&[0])), 0);
        assert_eq!(write_row_count(&delete_request_with_rows(&[0])), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_empty_batches() {
        assert_eq!(write_row_count(&insert_request(&[])), 0);
        assert_eq!(write_row_count(&delete_request(&[])), 0);
    }

    #[test]
    fn test_write_row_count_counts_arrow_ipc_bulk_insert_rows() {
        assert_eq!(write_row_count(&bulk_request_with_ipc(region(1), 3)), 3);
    }

    #[test]
    fn test_write_row_count_is_zero_for_empty_arrow_ipc_bulk_insert() {
        assert_eq!(write_row_count(&bulk_request_with_ipc(region(1), 0)), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_bulk_insert_without_body() {
        assert_eq!(write_row_count(&bulk_request(region(1))), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_invalid_arrow_ipc_header() {
        let mut request = bulk_request_with_ipc(region(1), 3);
        let Some(Body::BulkInsert(bulk)) = &mut request.body else {
            unreachable!()
        };
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &mut bulk.body else {
            unreachable!()
        };
        ipc.data_header = "invalid".into();

        assert_eq!(write_row_count(&request), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_non_record_batch_ipc_header() {
        let schema = Arc::new(Schema::new(vec![Field::new_dictionary(
            "a",
            DataType::UInt32,
            DataType::Utf8,
            false,
        )]));
        let dictionary = DictionaryArray::new(
            UInt32Array::from_value(0, 3),
            Arc::new(StringArray::from_iter_values(["x"])),
        );
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(dictionary)]).unwrap();
        let mut encoder = FlightEncoder::default();
        let _ = encoder.encode_schema(schema.as_ref());
        let encoded = encoder.encode(FlightMessage::RecordBatch(batch));
        let header = encoded.first().data_header.clone();
        let message = ipc::root_as_message(&header).unwrap();
        assert_eq!(message.header_type(), ipc::MessageHeader::DictionaryBatch);
        assert!(message.header_as_record_batch().is_none());

        let mut request = bulk_request_with_ipc(region(1), 3);
        let Some(Body::BulkInsert(bulk)) = &mut request.body else {
            unreachable!()
        };
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &mut bulk.body else {
            unreachable!()
        };
        ipc.data_header = header;

        assert_eq!(write_row_count(&request), 0);
    }

    #[test]
    fn test_write_row_count_is_zero_for_negative_record_batch_ipc_length() {
        let mut request = bulk_request_with_ipc(region(1), 3);
        let header = {
            let Some(Body::BulkInsert(bulk)) = &mut request.body else {
                unreachable!()
            };
            let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &mut bulk.body else {
                unreachable!()
            };
            let mut header = ipc.data_header.to_vec();
            set_record_batch_length(&mut header, -1);
            header
        };
        let message = ipc::root_as_message(&header).unwrap();
        assert_eq!(message.header_type(), ipc::MessageHeader::RecordBatch);
        let batch = message.header_as_record_batch().unwrap();
        assert_eq!(batch.length(), -1);

        let Some(Body::BulkInsert(bulk)) = &mut request.body else {
            unreachable!()
        };
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &mut bulk.body else {
            unreachable!()
        };
        ipc.data_header = header.into();

        assert_eq!(write_row_count(&request), 0);
    }

    #[test]
    fn test_zero_column_negative_length_ipc_decodes_as_max_rows_and_write_row_count_is_zero() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .unwrap();
        let (schema, data_header, payload) =
            common_grpc::flight::record_batch_to_ipc(batch).unwrap();
        let mut header = data_header.to_vec();
        set_record_batch_length(&mut header, -1);
        let message = ipc::root_as_message(&header).unwrap();
        assert_eq!(message.header_type(), ipc::MessageHeader::RecordBatch);
        assert_eq!(message.header_as_record_batch().unwrap().length(), -1);
        let data_header = bytes::Bytes::from(header);

        let mut decoder = FlightDecoder::try_from_schema_bytes(&schema).unwrap();
        let decoded = decoder
            .try_decode_record_batch(&data_header, &payload)
            .unwrap();
        assert_eq!(decoded.num_columns(), 0);
        assert_eq!(decoded.num_rows(), usize::MAX);

        let request = RegionRequest {
            header: None,
            body: Some(Body::BulkInsert(BulkInsertRequest {
                region_id: region(1).as_u64(),
                body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                    schema,
                    data_header,
                    payload,
                })),
                ..Default::default()
            })),
        };
        assert_eq!(write_row_count(&request), 0);
    }

    #[test]
    fn test_flight_decoder_rejects_negative_length_for_non_empty_record_batch() {
        let mut request = bulk_request_with_ipc(region(1), 3);
        let Some(Body::BulkInsert(bulk)) = &mut request.body else {
            unreachable!()
        };
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &mut bulk.body else {
            unreachable!()
        };
        let mut header = ipc.data_header.to_vec();
        set_record_batch_length(&mut header, -1);
        ipc.data_header = header.into();

        let mut decoder = FlightDecoder::try_from_schema_bytes(&ipc.schema).unwrap();
        let error = decoder
            .try_decode_record_batch(&ipc.data_header, &ipc.payload)
            .unwrap_err();

        assert!(
            matches!(
                &error,
                common_grpc::error::Error::Arrow {
                    error: datatypes::arrow::error::ArrowError::InvalidArgumentError(message),
                    ..
                } if message.contains("specified row count")
            ),
            "unexpected decoder error: {error}"
        );
    }

    /// Replaces the length field in a valid Arrow IPC RecordBatch header.
    fn set_record_batch_length(header: &mut [u8], length: i64) {
        fn u16_at(bytes: &[u8], offset: usize) -> usize {
            u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap()) as usize
        }

        fn u32_at(bytes: &[u8], offset: usize) -> usize {
            u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize
        }

        fn i32_at(bytes: &[u8], offset: usize) -> isize {
            i32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as isize
        }

        fn table_at(bytes: &[u8], offset: usize) -> usize {
            (offset as isize - i32_at(bytes, offset)) as usize
        }

        let message = u32_at(header, 0);
        let message_vtable = table_at(header, message);
        let header_field = message + u16_at(header, message_vtable + 8);
        let record_batch = header_field + u32_at(header, header_field);
        let record_batch_vtable = table_at(header, record_batch);
        let length_field = record_batch + u16_at(header, record_batch_vtable + 4);
        header[length_field..length_field + 8].copy_from_slice(&length.to_le_bytes());
    }

    #[test]
    fn test_write_row_count_skips_entries_without_rows() {
        let mut insert = insert_request_with_rows(&[2, 3, 4]);
        if let Some(Body::Inserts(inserts)) = &mut insert.body {
            inserts.requests[1].rows = None;
        }
        assert_eq!(write_row_count(&insert), 6);

        let mut delete = delete_request_with_rows(&[4, 2, 1]);
        if let Some(Body::Deletes(deletes)) = &mut delete.body {
            deletes.requests[1].rows = None;
        }
        assert_eq!(write_row_count(&delete), 5);
    }

    #[test]
    fn test_write_row_count_is_zero_for_non_write_requests() {
        let request = RegionRequest {
            header: None,
            body: Some(Body::Flush(FlushRequest {
                region_id: region(1).as_u64(),
            })),
        };
        assert_eq!(write_row_count(&request), 0);

        let empty_request = RegionRequest {
            header: None,
            body: None,
        };
        assert_eq!(write_row_count(&empty_request), 0);
    }
}
