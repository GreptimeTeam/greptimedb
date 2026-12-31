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

//! SST-only statistics requests and region RPC conversion.

mod request;
mod response;
mod scalar;

use async_trait::async_trait;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
pub use request::{
    ColumnSketchQuery, RankPopulation, RankTransform, SketchQuery, SketchRequest,
    SketchSamplingOptions, SketchTimeRange,
};
pub use response::{
    ColumnSketchResult, FrequentValue, RankBounds, SketchBucket, SketchCoverage, SketchGap,
    SketchGapReason, SketchResponse, SketchResultGroup, SketchSamplingInfo, SketchStatus,
    SketchValue,
};

use crate::storage::RegionId;

/// Optional engine capability for reading persisted sketches. Each call takes its own snapshot.
#[async_trait]
pub trait SketchReader: Send + Sync {
    /// Merges complete buckets and returns estimates with their coverage. Corrupt payloads are errors.
    async fn query(
        &self,
        region_id: RegionId,
        request: SketchRequest,
    ) -> Result<SketchResponse, BoxedError>;
}

fn invalid(reason: &str) -> BoxedError {
    BoxedError::new(PlainError::new(
        reason.to_string(),
        StatusCode::InvalidArguments,
    ))
}
