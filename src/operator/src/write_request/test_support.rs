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

//! Test-only helpers shared by write request and record tests.
//!
//! [`set_record_batch_length`] patches a serialized Arrow IPC RecordBatch
//! length and is shared by `write_request` tests and the
//! [`negative_record_batch_ipc_header`] fixture used by `record` tests.

use std::sync::Arc;

use common_grpc::flight::record_batch_to_ipc;
use datatypes::arrow::array::Int32Array;
use datatypes::arrow::datatypes::{DataType, Field, Schema};
use datatypes::arrow::ipc;
use datatypes::arrow::record_batch::RecordBatch;

/// Replaces the length field of the serialized Arrow IPC header's RecordBatch.
///
/// The header must contain a valid Arrow IPC message carrying a RecordBatch.
/// Every offset is traversed with checked arithmetic and bounds validation, and
/// the serialized length field is checked against the parsed RecordBatch length
/// before it is modified.
pub(crate) fn set_record_batch_length(header: &mut [u8], length: i64) {
    fn read_array<const N: usize>(buf: &[u8], pos: usize, what: &str) -> [u8; N] {
        let end = pos
            .checked_add(N)
            .unwrap_or_else(|| panic!("{what} position overflow at {pos}"));
        buf.get(pos..end)
            .unwrap_or_else(|| panic!("{what} out of bounds at {pos}..{end}"))
            .try_into()
            .unwrap()
    }

    fn table_field_pos(buf: &[u8], table_pos: usize, vtable_offset: usize) -> usize {
        let soffset = i32::from_le_bytes(read_array::<4>(buf, table_pos, "table vtable offset"));
        assert_ne!(
            soffset, 0,
            "table vtable offset is zero at table position {table_pos}"
        );
        let distance = usize::try_from(soffset.unsigned_abs())
            .expect("table vtable offset does not fit in usize");
        let vtable_pos = if soffset > 0 {
            table_pos
                .checked_sub(distance)
                .unwrap_or_else(|| panic!("table vtable position underflow at {table_pos}"))
        } else {
            table_pos
                .checked_add(distance)
                .unwrap_or_else(|| panic!("table vtable position overflow at {table_pos}"))
        };
        let vtable_header = read_array::<4>(buf, vtable_pos, "vtable header");
        let vtable_size = usize::from(u16::from_le_bytes([vtable_header[0], vtable_header[1]]));
        assert!(
            vtable_size >= 4,
            "vtable size {vtable_size} is smaller than the required header length at {vtable_pos}"
        );
        let vtable_end = vtable_pos
            .checked_add(vtable_size)
            .unwrap_or_else(|| panic!("vtable end overflow at {vtable_pos}"));
        assert!(
            vtable_end <= buf.len(),
            "vtable range {vtable_pos}..{vtable_end} is out of bounds for buffer length {}",
            buf.len()
        );

        let field_entry_end = vtable_offset
            .checked_add(2)
            .unwrap_or_else(|| panic!("vtable field entry end overflow at {vtable_offset}"));
        assert!(
            field_entry_end <= vtable_size,
            "vtable field entry at {vtable_offset}..{field_entry_end} exceeds vtable size {vtable_size}"
        );
        let field_entry_pos = vtable_pos
            .checked_add(vtable_offset)
            .unwrap_or_else(|| panic!("vtable field position overflow at {vtable_pos}"));
        let field_offset = usize::from(u16::from_le_bytes(read_array::<2>(
            buf,
            field_entry_pos,
            "vtable field offset",
        )));
        assert_ne!(field_offset, 0, "vtable field is missing");
        let field_pos = table_pos
            .checked_add(field_offset)
            .unwrap_or_else(|| panic!("table field position overflow at {table_pos}"));
        assert!(
            field_pos < buf.len(),
            "table field position {field_pos} is out of bounds for buffer length {}",
            buf.len()
        );
        field_pos
    }

    let parsed_length = {
        let message = ipc::root_as_message(header).expect("header is a valid Arrow IPC message");
        assert_eq!(
            message.header_type(),
            ipc::MessageHeader::RecordBatch,
            "message does not contain a RecordBatch"
        );
        message
            .header_as_record_batch()
            .expect("message does not contain a RecordBatch")
            .length()
    };

    let message_pos = usize::try_from(u32::from_le_bytes(read_array::<4>(
        header,
        0,
        "message root offset",
    )))
    .expect("message root offset does not fit in usize");
    assert!(
        message_pos < header.len(),
        "message position {message_pos} is out of bounds for buffer length {}",
        header.len()
    );
    let header_field_pos = table_field_pos(header, message_pos, ipc::Message::VT_HEADER as usize);
    let header_offset = usize::try_from(u32::from_le_bytes(read_array::<4>(
        header,
        header_field_pos,
        "message header offset",
    )))
    .expect("message header offset does not fit in usize");
    let record_batch_pos = header_field_pos
        .checked_add(header_offset)
        .unwrap_or_else(|| panic!("record batch position overflow at {header_field_pos}"));
    assert!(
        record_batch_pos < header.len(),
        "record batch position {record_batch_pos} is out of bounds for buffer length {}",
        header.len()
    );
    let length_pos = table_field_pos(
        header,
        record_batch_pos,
        ipc::RecordBatch::VT_LENGTH as usize,
    );
    let length_end = length_pos
        .checked_add(8)
        .unwrap_or_else(|| panic!("record batch length end overflow at {length_pos}"));
    let current_length =
        i64::from_le_bytes(read_array::<8>(header, length_pos, "record batch length"));
    assert_eq!(
        current_length, parsed_length,
        "serialized RecordBatch length does not match the parsed message"
    );
    header
        .get_mut(length_pos..length_end)
        .unwrap_or_else(|| {
            panic!("record batch length out of bounds at {length_pos}..{length_end}")
        })
        .copy_from_slice(&length.to_le_bytes());

    let message = ipc::root_as_message(header).unwrap();
    assert_eq!(message.header_type(), ipc::MessageHeader::RecordBatch);
    let batch = message
        .header_as_record_batch()
        .expect("patched header is still a RecordBatch");
    assert_eq!(batch.length(), length);
}

/// Builds an Arrow IPC header whose RecordBatch length is negative.
///
/// The header is patched through [`set_record_batch_length`].
pub(crate) fn negative_record_batch_ipc_header() -> Vec<u8> {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
        vec![Arc::new(Int32Array::from(vec![0; 3]))],
    )
    .unwrap();
    let (_, data_header, _) = record_batch_to_ipc(batch).unwrap();
    let mut header = data_header.to_vec();
    set_record_batch_length(&mut header, -1);
    header
}
