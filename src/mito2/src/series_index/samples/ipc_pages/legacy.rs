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

//! Full-key IPC encoding for historical sample fixtures.

use mito_codec::row_converter::sparse::MAX_SPARSE_KEY_BYTES;

use crate::error::Result;
use crate::series_index::samples::ipc_pages::{PageRuns, Run, failure, write_runs};
use crate::series_index::samples::{SampleIds, invalid, require, series_id};

const KEY_BYTES: usize = 64 * 1024;
const KEY_COUNT: usize = 128;
const MAX_KEY_AREA_BYTES: usize = 64 * 1024 * 1024;

#[derive(Default)]
pub struct KeyEncoder {
    previous_key: Vec<u8>,
}

impl KeyEncoder {
    pub(super) fn encode(
        &mut self,
        ids: &SampleIds<'_>,
        first: usize,
        rows: usize,
        directory: &mut Vec<u8>,
    ) -> Result<Option<PageRuns>> {
        let mut keys_in_page = Vec::<(&[u8], u16)>::new();
        for row in first..first + rows {
            let key = ids.bytes(row)?;
            let end = (row - first + 1) as u16;
            match keys_in_page.last_mut() {
                Some((last, count)) if *last == key => *count = end,
                Some((last, _)) if *last > key => return Err(invalid("unsorted IPC page keys")),
                _ => keys_in_page.push((key, end)),
            }
        }
        require(
            self.previous_key.as_slice() <= keys_in_page[0].0,
            "unsorted IPC page boundary",
        )?;
        let mut runs = Vec::with_capacity(keys_in_page.len());
        let mut raw = Vec::new();
        let mut key_area = Vec::new();
        let mut frames = Vec::new();
        let mut frame_count = 0;
        let mut offset = 0;
        while offset < keys_in_page.len() {
            raw.clear();
            let first = offset;
            while let Some(&(key, end)) = keys_in_page.get(offset) {
                require(
                    key.len() <= MAX_SPARSE_KEY_BYTES,
                    "IPC key exceeds byte limit",
                )?;
                if first != offset
                    && (offset - first == KEY_COUNT || raw.len() + key.len() + 4 > KEY_BYTES)
                {
                    break;
                }
                raw.extend((key.len() as u32).to_le_bytes());
                raw.extend_from_slice(key);
                runs.push(Run {
                    id: series_id(key)?,
                    end,
                });
                offset += 1;
            }
            let stored = zstd::bulk::compress(&raw, 1).map_err(failure)?;
            if key_area.len() + stored.len() > MAX_KEY_AREA_BYTES {
                return Ok(None);
            }
            frames.extend((first as u16).to_le_bytes());
            frames.extend((key_area.len() as u64).to_le_bytes());
            frames.extend((stored.len() as u32).to_le_bytes());
            frames.extend((raw.len() as u32).to_le_bytes());
            frame_count += 1;
            key_area.extend_from_slice(&stored);
        }
        write_runs(directory, &runs, frame_count);
        directory.extend_from_slice(&frames);
        self.previous_key.clear();
        self.previous_key
            .extend_from_slice(keys_in_page.last().unwrap().0);
        Ok(Some(PageRuns {
            new_series: runs.len() as u64,
            runs,
            key_area,
        }))
    }
}
