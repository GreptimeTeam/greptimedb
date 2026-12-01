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

//! Encoding for variable-length sketch items shared by both item sketches.

use datasketches::codec::{SketchBytes, SketchSlice};
use datasketches::error::{Error, ErrorKind};

pub(crate) fn write_item(item: &[u8], output: &mut SketchBytes) {
    output.write_u64_le(item.len() as u64);
    output.write(item);
}

pub(crate) fn read_item<T: for<'a> From<&'a [u8]>>(
    input: &mut SketchSlice<'_>,
) -> Result<T, Error> {
    let len = input
        .read_u64_le()
        .map_err(|e| Error::new(ErrorKind::InvalidData, e.to_string()))?;
    let item = usize::try_from(len)
        .ok()
        .and_then(|len| input.remaining().get(..len))
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "invalid sketch item length"))?;
    let len = item.len();
    let value = T::from(item);
    input.advance(len);
    Ok(value)
}
