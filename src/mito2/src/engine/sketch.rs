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

use async_trait::async_trait;
use common_error::ext::BoxedError;
use common_time::range::TimestampRange;
use snafu::OptionExt;
use store_api::sketch::{SketchReader, SketchRequest, SketchResponse};
use store_api::storage::RegionId;

use crate::engine::MitoEngine;
use crate::error::UnsupportedOperationSnafu;
use crate::sst::index::sketch_reader::SketchReadContext;

#[async_trait]
impl SketchReader for MitoEngine {
    async fn stat(
        &self,
        region_id: RegionId,
        request: SketchRequest,
    ) -> Result<SketchResponse, BoxedError> {
        self.read_sketch(region_id, request, false).await
    }

    async fn query(
        &self,
        region_id: RegionId,
        request: SketchRequest,
    ) -> Result<SketchResponse, BoxedError> {
        self.read_sketch(region_id, request, true).await
    }
}

impl MitoEngine {
    async fn read_sketch(
        &self,
        region_id: RegionId,
        request: SketchRequest,
        query: bool,
    ) -> Result<SketchResponse, BoxedError> {
        request.validate()?;
        let snapshot = self.build_index_snapshot(region_id)?;
        let handler = self
            .inner
            .sketch_read_handler
            .as_ref()
            .with_context(|| UnsupportedOperationSnafu {
                err_msg: "read sketches".to_string(),
            })
            .map_err(BoxedError::new)?;
        let max_bytes = handler
            .max_read_bytes()
            .min(request.max_read_bytes.unwrap_or(u64::MAX));
        let snapshot = snapshot.with_payload_budget(max_bytes);
        let range = TimestampRange::new(request.time_range.start, request.time_range.end)
            .expect("validated time range");
        let ctx = SketchReadContext::new(&snapshot, range, request.sampling, max_bytes)?;
        if query {
            handler.query(ctx, &request).await
        } else {
            handler.stat(ctx, &request).await
        }
    }
}

#[cfg(test)]
mod tests {
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_time::Timestamp;
    use store_api::sketch::{SketchQuery, SketchTimeRange};

    use super::*;
    use crate::test_util::TestEnv;

    #[tokio::test]
    async fn test_invalid_request_precedes_region_lookup() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let request = SketchRequest {
            sampling: None,
            max_read_bytes: None,
            time_range: SketchTimeRange {
                start: Timestamp::new_microsecond(1001),
                end: Timestamp::new_microsecond(1000),
            },
            columns: vec!["value".into()],
            queries: vec![SketchQuery::DistinctCount],
        };
        let region_id = RegionId::new(1, 1);
        assert_eq!(
            SketchReader::stat(&engine, region_id, request.clone())
                .await
                .unwrap_err()
                .status_code(),
            StatusCode::InvalidArguments
        );
        assert_eq!(
            SketchReader::query(&engine, region_id, request)
                .await
                .unwrap_err()
                .status_code(),
            StatusCode::InvalidArguments
        );
    }
}
