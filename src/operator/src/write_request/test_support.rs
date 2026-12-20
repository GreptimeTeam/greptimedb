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

//! Test-only helpers shared by write request tests.

/// Replaces the length field of the serialized Arrow IPC header's RecordBatch.
///
/// The header must contain a valid Arrow IPC message carrying a RecordBatch.
pub(crate) fn set_record_batch_length(header: &mut [u8], length: i64) {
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
