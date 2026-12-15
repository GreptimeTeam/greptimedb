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

use puffin::puffin_manager::{GuardWithMetadata, PuffinReader};

use crate::sst::index::puffin_manager::{SstPuffinBlob, SstPuffinReader};

pub(crate) mod applier;
pub(crate) mod creator;

pub(crate) const INDEX_BLOB_TYPE: &str = "greptime-inverted-index-v1";

pub(crate) const INDEX_BLOB_TYPE_V2: &str = "greptime-inverted-index-v2";

/// Both cache and remote reads must select the same blob for a file generation.
/// A corrupt V2 must surface its error instead of consulting the empty V1.
pub(crate) async fn inverted_blob(
    reader: &SstPuffinReader,
) -> puffin::error::Result<GuardWithMetadata<SstPuffinBlob>> {
    let key = if reader.blob_metadata(INDEX_BLOB_TYPE_V2).await?.is_some() {
        INDEX_BLOB_TYPE_V2
    } else {
        INDEX_BLOB_TYPE
    };
    reader.blob(key).await
}
