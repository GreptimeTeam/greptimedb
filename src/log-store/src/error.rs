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
use std::sync::Arc;

use common_error::ext::{BoxedError, ErrorExt, RetryHint, retry_hint_from_io_error};
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use common_runtime::error::Error as RuntimeError;
use common_wal::kafka::{rskafka_client_error_to_retry_hint, rskafka_client_error_to_status_code};
use object_store::error::retry_hint_from_opendal_error;
use serde_json::error::Error as JsonError;
use snafu::{Location, Snafu};
use store_api::storage::RegionId;

/// Errors opening a metadata backend from a RaftEngine URL.
#[derive(Snafu)]
#[snafu(visibility(pub(crate)))]
#[stack_trace_debug]
pub enum OpenMetadataError {
    #[snafu(display("Failed to open metadata kvbackend"))]
    OpenMetadataKvBackend {
        #[snafu(implicit)]
        location: Location,
        source: BoxedError,
    },

    #[snafu(display("Failed to parse url: {}", url))]
    ParseUrl {
        url: String,
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: url::ParseError,
    },

    #[snafu(display("Invalid url scheme: {}", scheme))]
    InvalidUrlScheme { scheme: String },
}

impl ErrorExt for OpenMetadataError {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn status_code(&self) -> StatusCode {
        match self {
            Self::OpenMetadataKvBackend { source, .. } => source.status_code(),
            Self::ParseUrl { .. } | Self::InvalidUrlScheme { .. } => StatusCode::InvalidArguments,
        }
    }
}

#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("Failed to create TLS Config"))]
    TlsConfig {
        #[snafu(implicit)]
        location: Location,
        source: common_wal::error::Error,
    },

    #[snafu(display("Invalid provider type, expected: {}, actual: {}", expected, actual))]
    InvalidProvider {
        #[snafu(implicit)]
        location: Location,
        expected: String,
        actual: String,
    },

    #[snafu(display("Failed to start log store task: {}", name))]
    StartWalTask {
        name: String,
        #[snafu(implicit)]
        location: Location,
        source: RuntimeError,
    },

    #[snafu(display("Failed to stop log store task: {}", name))]
    StopWalTask {
        name: String,
        #[snafu(implicit)]
        location: Location,
        source: RuntimeError,
    },

    #[snafu(display("Failed to add entry to LogBatch"))]
    AddEntryLogBatch {
        #[snafu(source)]
        error: raft_engine::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to perform raft-engine operation"))]
    RaftEngine {
        #[snafu(source)]
        error: raft_engine::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to perform IO on path: {}", path))]
    Io {
        path: String,
        #[snafu(source)]
        error: std::io::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to join a blocking task of the log store"))]
    Join {
        #[snafu(source)]
        error: tokio::task::JoinError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Object store WAL I/O permit is already installed"))]
    WalIoPermitAlreadyInstalled {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Log store not started yet"))]
    IllegalState {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Namespace is illegal: {}", ns))]
    IllegalNamespace {
        ns: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Failed to fetch entries from namespace: {}, start: {}, end: {}, max size: {}",
        ns,
        start,
        end,
        max_size,
    ))]
    FetchEntry {
        ns: u64,
        start: u64,
        end: u64,
        max_size: usize,
        #[snafu(source)]
        error: raft_engine::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Cannot override compacted entry, namespace: {}, first index: {}, attempt index: {}",
        namespace,
        first_index,
        attempt_index
    ))]
    OverrideCompactedEntry {
        namespace: u64,
        first_index: u64,
        attempt_index: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Failed to build a Kafka client, broker endpoints: {:?}",
        broker_endpoints
    ))]
    BuildClient {
        broker_endpoints: Vec<String>,
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: rskafka::client::error::Error,
    },

    #[snafu(display(
        "Failed to build a Kafka partition client, topic: {}, partition: {}",
        topic,
        partition
    ))]
    BuildPartitionClient {
        topic: String,
        partition: i32,
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: rskafka::client::error::Error,
    },

    #[snafu(display("Missing required key in a record"))]
    MissingKey {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Missing required value in a record"))]
    MissingValue {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to produce batch records to Kafka"))]
    BatchProduce {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: rskafka::client::error::Error,
    },

    #[snafu(display("Failed to read a record from Kafka, topic: {}", topic))]
    ConsumeRecord {
        topic: String,
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: rskafka::client::error::Error,
    },

    #[snafu(display("Failed to get the latest offset, topic: {}", topic))]
    GetOffset {
        topic: String,
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: rskafka::client::error::Error,
    },

    #[snafu(display("Failed to encode object into json"))]
    EncodeJson {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: JsonError,
    },

    #[snafu(display("Failed to decode object from json"))]
    DecodeJson {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: JsonError,
    },

    #[snafu(display("The record sequence is not legal, error: {}", error))]
    IllegalSequence {
        #[snafu(implicit)]
        location: Location,
        error: String,
    },

    #[snafu(display(
        "Attempt to append discontinuous log entry, region: {}, last index: {}, attempt index: {}",
        region_id,
        last_index,
        attempt_index
    ))]
    DiscontinuousLogIndex {
        region_id: RegionId,
        last_index: u64,
        attempt_index: u64,
    },

    #[snafu(display("OrderedBatchProducer is stopped",))]
    OrderedBatchProducerStopped {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to wait for ProduceResultReceiver"))]
    WaitProduceResultReceiver {
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: tokio::sync::oneshot::error::RecvError,
    },

    #[snafu(display(
        "The length of meta if exceeded the limit: {}, actual: {}",
        limit,
        actual
    ))]
    MetaLengthExceededLimit {
        #[snafu(implicit)]
        location: Location,
        limit: usize,
        actual: usize,
    },

    #[snafu(display("No max value"))]
    NoMaxValue {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Corrupted WAL object, {}", reason))]
    CorruptedWalObject {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid WAL object store, {}", reason))]
    InvalidWalObjectStore {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Object store WAL region mismatch, supplied region: {}, {}",
        region_id,
        reason
    ))]
    MismatchedWalRegion {
        region_id: RegionId,
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Invalid WAL entry range, region: {}, start: {}, end: {}",
        region_id,
        start_entry_id,
        end_entry_id
    ))]
    InvalidWalEntryRange {
        region_id: RegionId,
        start_entry_id: u64,
        end_entry_id: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Incomplete multipart WAL entry of region {}", region_id))]
    IncompleteWalEntry {
        region_id: RegionId,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Oversized WAL entry of region {}, payload: {} bytes, limit: {} bytes",
        region_id,
        payload_len,
        max_payload_len
    ))]
    OversizedWalEntry {
        region_id: RegionId,
        payload_len: usize,
        max_payload_len: usize,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("WAL object sequence is exhausted, last sequence: {}", last_object_seq))]
    WalObjectSequenceExhausted {
        last_object_seq: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "WAL object sequence {} is not settled: the open batch has assigned entry ids under it",
        object_seq
    ))]
    WalObjectSequenceUnsettled {
        object_seq: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "WAL entry positions of region {} in one object are exhausted",
        region_id
    ))]
    WalEntryPositionExhausted {
        region_id: RegionId,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("WAL object already exists with different content, path: {}", path))]
    WalObjectConflict {
        path: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "WAL object {} was written by the earlier epoch {}, this store writes epoch {}",
        path,
        existing_epoch,
        epoch
    ))]
    StaleWalObject {
        path: String,
        existing_epoch: u64,
        epoch: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "WAL object {} that starts epoch {} was already present, so the open cannot tell whether it wrote it",
        path,
        epoch
    ))]
    UnconfirmedWalEpochStart {
        path: String,
        epoch: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to {} WAL object, path: {}", operation, path))]
    WalObjectStore {
        operation: &'static str,
        path: String,
        #[snafu(source)]
        error: object_store::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to fetch a segment of WAL object, path: {}", path))]
    WalSegmentFetch {
        path: String,
        #[snafu(source)]
        error: tokio::task::JoinError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid WAL object, path: {}", path))]
    InvalidWalObject {
        path: String,
        #[snafu(source(from(Error, Box::new)))]
        source: Box<Error>,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Object store WAL prefix mismatch, expected: {}, actual: {}",
        expected,
        actual
    ))]
    MismatchedWalPrefix {
        expected: String,
        actual: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Object store WAL prefix {} on {} does not hold the history of region {}: {}. \
         If the WAL was moved, stop the instance, copy every object under the prefix from the \
         old location to this one and start again. If the old WAL is lost, start once with \
         `[wal].accept_missing_history = true`, which opens the region without its writes that \
         were not flushed, and turn the option off again once the instance has written to the WAL",
        prefix,
        storage,
        region_id,
        reason
    ))]
    MissingWalHistory {
        region_id: RegionId,
        prefix: String,
        /// The storage the prefix is read from, as configured.
        storage: String,
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Source WAL prefix {prefix} on {storage} does not hold the history of region {region_id}: {reason}. \
         Check the source node prefix and whether its WAL objects were reclaimed or moved"
    ))]
    MissingSourceWalHistory {
        region_id: RegionId,
        prefix: String,
        storage: String,
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Object store WAL gave up its start object {} after refusing a region without its history, and accepts nothing more until it opens again",
        path
    ))]
    WalStartWithdrawn {
        path: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Object store WAL log store is stopped"))]
    ObjectStoreWalStopped {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Object store WAL node lease is unavailable or expired"))]
    ObjectStoreWalLeaseExpired {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Object store WAL operation failed"))]
    ObjectStoreWal {
        source: Arc<Error>,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Object store WAL rejects appends until the object store accepts its acknowledged backlog"
    ))]
    ObjectStoreWalFailing {
        source: Arc<Error>,
        #[snafu(implicit)]
        location: Location,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

impl ErrorExt for Error {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn status_code(&self) -> StatusCode {
        use Error::*;

        match self {
            TlsConfig { .. }
            | InvalidProvider { .. }
            | IllegalNamespace { .. }
            | MissingKey { .. }
            | MissingValue { .. }
            | OverrideCompactedEntry { .. }
            | InvalidWalObjectStore { .. }
            | MismatchedWalPrefix { .. }
            | MissingWalHistory { .. }
            | MissingSourceWalHistory { .. }
            | MismatchedWalRegion { .. }
            | IncompleteWalEntry { .. }
            | OversizedWalEntry { .. }
            | InvalidWalEntryRange { .. } => StatusCode::InvalidArguments,
            StartWalTask { .. }
            | StopWalTask { .. }
            | Join { .. }
            | NoMaxValue { .. }
            | EncodeJson { .. }
            | DecodeJson { .. }
            | IllegalSequence { .. }
            | DiscontinuousLogIndex { .. }
            | WaitProduceResultReceiver { .. }
            | MetaLengthExceededLimit { .. }
            | WalStartWithdrawn { .. }
            | WalSegmentFetch { .. } => StatusCode::Internal,

            CorruptedWalObject { .. }
            | WalObjectConflict { .. }
            | WalObjectSequenceExhausted { .. }
            | WalEntryPositionExhausted { .. } => StatusCode::Unexpected,
            IllegalState { .. }
            | ObjectStoreWalStopped { .. }
            | OrderedBatchProducerStopped { .. }
            | WalObjectSequenceUnsettled { .. }
            | WalIoPermitAlreadyInstalled { .. } => StatusCode::IllegalState,

            InvalidWalObject { source, .. } => source.status_code(),
            ObjectStoreWal { source, .. } => source.status_code(),
            ObjectStoreWalFailing { .. } => StatusCode::StorageUnavailable,
            ObjectStoreWalLeaseExpired { .. } => StatusCode::RegionNotReady,

            // Object store related errors
            WalObjectStore { .. }
            | StaleWalObject { .. }
            | UnconfirmedWalEpochStart { .. }
            | Io { .. } => StatusCode::StorageUnavailable,
            // Raft engine
            FetchEntry { .. } | RaftEngine { .. } | AddEntryLogBatch { .. } => {
                StatusCode::StorageUnavailable
            }
            // Kafka producer related errors
            BuildClient { error, .. }
            | BuildPartitionClient { error, .. }
            | BatchProduce { error, .. }
            | GetOffset { error, .. }
            | ConsumeRecord { error, .. } => rskafka_client_error_to_status_code(error),
        }
    }

    fn retry_hint(&self) -> RetryHint {
        use Error::*;

        match self {
            WalObjectStore { error, .. } => retry_hint_from_opendal_error(error),
            ObjectStoreWal { source, .. } => source.retry_hint(),
            Io { error, .. } => retry_hint_from_io_error(error),
            FetchEntry { .. }
            | RaftEngine { .. }
            | AddEntryLogBatch { .. }
            | WalObjectSequenceUnsettled { .. }
            | StaleWalObject { .. }
            | UnconfirmedWalEpochStart { .. }
            | ObjectStoreWalFailing { .. } => RetryHint::Retryable,
            ObjectStoreWalLeaseExpired { .. } => RetryHint::RetryAfterRouteRefresh,
            BuildClient { error, .. }
            | BuildPartitionClient { error, .. }
            | BatchProduce { error, .. }
            | GetOffset { error, .. }
            | ConsumeRecord { error, .. } => rskafka_client_error_to_retry_hint(error),
            _ => RetryHint::NonRetryable,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rskafka_client_error_to_status_code() {
        use std::time::Duration;

        use rskafka::client::error::{Error as KafkaError, RequestError};
        use rskafka::protocol::api_key::ApiKey;
        use rskafka::{BackoffError, ConnectionError};

        let backoff_err = BackoffError::DeadlineExceded {
            deadline: Duration::from_secs(1),
            source: Box::new(std::io::Error::other("retry failed")),
        };

        let conn_err = KafkaError::Connection(ConnectionError::RetryFailed(backoff_err));
        assert_eq!(
            rskafka_client_error_to_status_code(&conn_err),
            StatusCode::StorageUnavailable
        );

        let req_err = KafkaError::Request(RequestError::IO(std::io::Error::other("io error")));
        assert_eq!(
            rskafka_client_error_to_status_code(&req_err),
            StatusCode::StorageUnavailable
        );

        for error in [
            KafkaError::Request(RequestError::NoVersionMatch {
                api_key: ApiKey::Produce,
            }),
            KafkaError::Connection(ConnectionError::Metadata(RequestError::NoVersionMatch {
                api_key: ApiKey::Metadata,
            })),
        ] {
            assert_eq!(
                rskafka_client_error_to_status_code(&error),
                StatusCode::Internal
            );
            assert_eq!(
                rskafka_client_error_to_retry_hint(&error),
                RetryHint::NonRetryable
            );
        }

        let invalid_resp_err = KafkaError::InvalidResponse("invalid".to_string());
        assert_eq!(
            rskafka_client_error_to_status_code(&invalid_resp_err),
            StatusCode::Internal
        );
        assert_eq!(
            rskafka_client_error_to_retry_hint(&invalid_resp_err),
            RetryHint::NonRetryable
        );

        let retry_err = KafkaError::RetryFailed(BackoffError::DeadlineExceded {
            deadline: Duration::from_secs(1),
            source: Box::new(std::io::Error::other("retry failed")),
        });
        assert_eq!(
            rskafka_client_error_to_status_code(&retry_err),
            StatusCode::StorageUnavailable
        );

        assert_eq!(
            rskafka_client_error_to_status_code(&KafkaError::Timeout),
            StatusCode::StorageUnavailable
        );
    }

    #[test]
    fn test_wal_lifecycle_errors_are_non_retryable() {
        for error in [
            IllegalStateSnafu.build(),
            OrderedBatchProducerStoppedSnafu.build(),
            ObjectStoreWalStoppedSnafu.build(),
        ] {
            assert_eq!(error.status_code(), StatusCode::IllegalState);
            assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
        }
    }
}
