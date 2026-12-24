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

use std::any::Any;

use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use common_meta::peer::Peer;
use object_store::Error as ObjectStoreError;
use snafu::{Location, Snafu};
use store_api::storage::{RegionId, TableId};

#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("Failed to get table metadata"))]
    TableMetadata {
        #[snafu(implicit)]
        location: Location,
        source: common_meta::error::Error,
    },

    #[snafu(display("Failed to build create region request for region: {region_id}"))]
    BuildCreateRegionRequest {
        region_id: RegionId,
        #[snafu(implicit)]
        location: Location,
        source: common_meta::error::Error,
    },

    #[snafu(display("Unexpected error: {}", msg))]
    Unexpected {
        msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Missing config, msg: {}", msg))]
    MissingConfig {
        msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to parse proxy options: {}", error))]
    ParseProxyOpts {
        #[snafu(source)]
        error: reqwest::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to build reqwest client: {}", error))]
    BuildClient {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: reqwest::Error,
    },

    #[snafu(display("Failed to run http request: {reason}"))]
    HttpQuerySql {
        reason: String,
        #[snafu(source)]
        error: reqwest::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Empty result from output"))]
    EmptyResult {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to manipulate file"))]
    FileIo {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: std::io::Error,
    },

    #[snafu(display("Other error"))]
    Other {
        source: BoxedError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Cannot find schema {schema} in catalog {catalog}{}",
        schema_candidates_hint(candidates)
    ))]
    SchemaNotFound {
        catalog: String,
        schema: String,
        candidates: Vec<String>,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Table not found: {table_id}"))]
    TableNotFound {
        table_id: TableId,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("OpenDAL operator failed"))]
    OpenDal {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: ObjectStoreError,
    },

    #[snafu(display("Output directory not set"))]
    OutputDirNotSet {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Empty store addresses"))]
    EmptyStoreAddrs {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Unsupported memory backend"))]
    UnsupportedMemoryBackend {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid arguments: {}", msg))]
    InvalidArguments {
        msg: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to init backend"))]
    InitBackend {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: ObjectStoreError,
    },

    #[snafu(display("Covert column schemas to defs failed"))]
    CovertColumnSchemasToDefs {
        #[snafu(implicit)]
        location: Location,
        source: operator::error::Error,
    },

    #[snafu(display("Failed to send request to datanode: {}", peer))]
    SendRequestToDatanode {
        peer: Peer,
        #[snafu(implicit)]
        location: Location,
        source: common_meta::error::Error,
    },

    #[snafu(display("Failed to get current directory"))]
    GetCurrentDir {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: std::io::Error,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

/// Reports names in `candidates` that differ from a requested name only by case.
pub(crate) fn schema_candidates_hint(candidates: &[String]) -> String {
    if candidates.is_empty() {
        String::new()
    } else {
        format!("; case-insensitive matches: {}", candidates.join(", "))
    }
}

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Error::TableMetadata { source, .. }
            | Error::BuildCreateRegionRequest { source, .. } => source.status_code(),

            Error::MissingConfig { .. }
            | Error::EmptyResult { .. }
            | Error::UnsupportedMemoryBackend { .. }
            | Error::InvalidArguments { .. }
            | Error::ParseProxyOpts { .. } => StatusCode::InvalidArguments,

            Error::CovertColumnSchemasToDefs { source, .. } => source.status_code(),
            Error::SendRequestToDatanode { source, .. } => source.status_code(),

            Error::HttpQuerySql { .. } => StatusCode::Internal,
            Error::Unexpected { .. } => StatusCode::Unexpected,

            Error::FileIo { .. } | Error::BuildClient { .. } => StatusCode::Unexpected,

            Error::Other { source, .. } => source.status_code(),
            Error::OpenDal { .. } | Error::InitBackend { .. } => StatusCode::Internal,
            Error::OutputDirNotSet { .. } | Error::EmptyStoreAddrs { .. } => {
                StatusCode::InvalidArguments
            }

            Error::GetCurrentDir { .. } => StatusCode::Internal,
            Error::TableNotFound { .. } => StatusCode::TableNotFound,
            Error::SchemaNotFound { .. } => StatusCode::DatabaseNotFound,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
