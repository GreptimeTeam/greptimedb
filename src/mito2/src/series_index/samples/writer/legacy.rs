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

//! Sparse key storage for legacy series-block fixtures.

use std::cmp::Ordering;

use crate::error::Result;
use crate::series_index::samples::metadata::KeyRef;
use crate::series_index::samples::{invalid, key_pages};

#[derive(Default)]
pub(super) struct BlockKeys {
    current: Vec<u8>,
    group: Vec<u8>,
    reference: Option<KeyRef>,
}

impl BlockKeys {
    pub(super) fn compare(&self, key: &[u8]) -> Ordering {
        self.current.as_slice().cmp(key)
    }

    pub(super) fn start_series(&mut self, key: &[u8]) {
        self.current.clear();
        self.current.extend_from_slice(key);
        self.reference = None;
    }

    pub(super) fn sizes(&self) -> (u64, u64) {
        (self.group.len() as u64, self.current.len() as u64)
    }

    /// Consecutive blocks for one series share a key within each group.
    pub(super) fn reference(&mut self) -> Result<KeyRef> {
        if let Some(reference) = self.reference {
            return Ok(reference);
        }
        let reference = KeyRef {
            offset: self.group.len() as u64,
            length: u32::try_from(self.current.len())
                .map_err(|_| invalid("sample series key exceeds 4 GiB"))?,
        };
        self.group.extend_from_slice(&self.current);
        self.reference = Some(reference);
        Ok(reference)
    }

    pub(super) fn finish_group(
        &mut self,
        compressor: &mut zstd::bulk::Compressor<'_>,
    ) -> Result<Vec<u8>> {
        let frames = key_pages::encode(&self.group, compressor)?;
        self.group.clear();
        // The current series can continue in the next group.
        self.reference = None;
        Ok(frames)
    }
}
