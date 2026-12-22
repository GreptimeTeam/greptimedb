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

/// Default upper bound of a table-less COPY FROM STDIN payload (influxdb
/// line protocol, OTLP, Prometheus Remote Write). One COPY statement is one
/// bounded ingestion request (the whole payload is buffered like one HTTP
/// request body); a larger import is multiple COPY statements. Deployments
/// override it with `postgres.max_copy_in_payload` (0 disables the bound).
pub const COPY_IN_MAX_PAYLOAD_BYTES: u64 = 64 * 1024 * 1024;
