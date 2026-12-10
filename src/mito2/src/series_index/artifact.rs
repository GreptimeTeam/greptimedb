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

//! Immutable, potentially multi-object format outputs.

use crate::error::Error;
use crate::series_index::columnar::invalid;
use crate::sst::file::NarthexSamplePartMeta;

/// One immutable object produced by a backend build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ArtifactObject {
    pub(crate) path: String,
    pub(crate) file_size: u64,
    /// Encoded metadata at the end of a samples part.
    pub(crate) tail_size: Option<u64>,
}

impl TryFrom<&ArtifactObject> for NarthexSamplePartMeta {
    type Error = Error;

    fn try_from(object: &ArtifactObject) -> Result<Self, Self::Error> {
        let tail_size = object
            .tail_size
            .ok_or_else(|| invalid("missing sample part tail size"))?;
        Ok(Self {
            file_size: object.file_size,
            tail_size,
        })
    }
}

/// Inventory of the objects produced by one writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ArtifactMetadata {
    /// Every object owned by this build, in part order.
    pub(crate) objects: Vec<ArtifactObject>,
    pub(crate) file_size: u64,
}
