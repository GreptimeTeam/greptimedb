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

use common_error::ext::{ErrorExt, RetryHint, retry_hint_from_io_error};
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use snafu::{Location, Snafu};

use crate::data::export_v2::manifest::ChunkStatus;
use crate::error::schema_candidates_hint;

#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("Invalid packed snapshot: {reason}"))]
    InvalidPackedSnapshot { reason: String },

    #[snafu(display("The first run of the incremental snapshot is not complete"))]
    SnapshotNotPublished {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "The snapshot changed during the import and no longer lists chunks {chunks:?}. The target may lack rows of these chunks. Discard the imported data, delete the import state file at '{state_path}', and import again."
    ))]
    SnapshotChanged {
        chunks: Vec<u32>,
        state_path: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Snapshot not found at '{}'", uri))]
    SnapshotNotFound {
        uri: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Legacy checkpoint found; finish this restore with the old CLI."))]
    LegacyCheckpoint {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Schema '{schema}' not found in snapshot{}",
        schema_candidates_hint(candidates)
    ))]
    SchemaNotInSnapshot {
        schema: String,
        candidates: Vec<String>,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Incomplete snapshot: chunk {} has status {:?}", chunk_id, status))]
    IncompleteSnapshot {
        chunk_id: u32,
        status: ChunkStatus,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Snapshot is inconsistent: chunk {} is marked completed but its file manifest is empty",
        chunk_id
    ))]
    EmptyChunkManifest {
        chunk_id: u32,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Snapshot is inconsistent: chunk {} for schema '{}' is marked completed but no files were found under '{}'",
        chunk_id,
        schema,
        path
    ))]
    MissingChunkData {
        chunk_id: u32,
        schema: String,
        path: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Chunk {} import failed for schema '{}'", chunk_id, schema))]
    ChunkImportFailed {
        chunk_id: u32,
        schema: String,
        #[snafu(source)]
        error: crate::data::export_v2::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Snapshot storage error"))]
    SnapshotStorage {
        #[snafu(source)]
        error: crate::data::export_v2::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Database error"))]
    Database {
        #[snafu(source)]
        error: crate::error::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to parse import state file"))]
    ImportStateParse {
        #[snafu(source)]
        error: serde_json::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Import state I/O failed at '{}': {}", path, error))]
    ImportStateIo {
        path: String,
        #[snafu(source)]
        error: std::io::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Import state is already locked at '{}'", path))]
    ImportStateLocked {
        path: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Failed to determine import state path for snapshot '{}'. Set HOME, USERPROFILE, or run from a valid current directory.",
        snapshot_id
    ))]
    ImportStatePathUnavailable {
        snapshot_id: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Import state at '{}' does not match current import: {}. Either rerun with matching import arguments, or delete the state file to start over (DDL will be re-executed).",
        path,
        reason
    ))]
    ImportStateMismatch {
        path: String,
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[cfg(test)]
    #[snafu(display("Test task failed: {}", message))]
    TestTaskFailed {
        message: String,
        retryable: bool,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Import state references unknown task: chunk {}, schema '{}'",
        chunk_id,
        schema
    ))]
    ImportStateUnknownTask {
        chunk_id: u32,
        schema: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Import state at '{}' is not ready for data import: DDL has not been marked completed",
        path
    ))]
    ImportStateDdlIncomplete {
        path: String,
        #[snafu(implicit)]
        location: Location,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Error::SnapshotNotFound { .. }
            | Error::SchemaNotInSnapshot { .. }
            | Error::LegacyCheckpoint { .. }
            | Error::IncompleteSnapshot { .. }
            | Error::EmptyChunkManifest { .. }
            | Error::InvalidPackedSnapshot { .. }
            | Error::SnapshotNotPublished { .. }
            | Error::MissingChunkData { .. } => StatusCode::InvalidArguments,
            Error::ImportStatePathUnavailable { .. }
            | Error::ImportStateUnknownTask { .. }
            | Error::ImportStateDdlIncomplete { .. } => StatusCode::Unexpected,
            Error::ImportStateMismatch { .. } => StatusCode::InvalidArguments,
            #[cfg(test)]
            Error::TestTaskFailed { retryable, .. } => {
                if *retryable {
                    StatusCode::StorageUnavailable
                } else {
                    StatusCode::InvalidArguments
                }
            }
            Error::Database { error, .. } => error.status_code(),
            Error::SnapshotStorage { error, .. } | Error::ChunkImportFailed { error, .. } => {
                error.status_code()
            }
            Error::ImportStateParse { .. } => StatusCode::Internal,
            Error::ImportStateIo { .. } => StatusCode::StorageUnavailable,
            Error::ImportStateLocked { .. } | Error::SnapshotChanged { .. } => {
                StatusCode::IllegalState
            }
        }
    }

    fn retry_hint(&self) -> RetryHint {
        match self {
            #[cfg(test)]
            Error::TestTaskFailed { retryable, .. } => {
                if *retryable {
                    RetryHint::Retryable
                } else {
                    RetryHint::NonRetryable
                }
            }
            Error::Database { error, .. } => error.retry_hint(),
            Error::SnapshotStorage { error, .. } | Error::ChunkImportFailed { error, .. } => {
                error.retry_hint()
            }
            Error::ImportStateIo { error, .. } => retry_hint_from_io_error(error),
            _ => RetryHint::NonRetryable,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
