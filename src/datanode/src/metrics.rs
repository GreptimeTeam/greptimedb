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

use lazy_static::lazy_static;
use prometheus::*;

/// Region request type label.
pub const REGION_REQUEST_TYPE: &str = "datanode_region_request_type";
const REGION_REQUEST_CODE: &str = "code";

pub const REGION_ROLE: &str = "region_role";
pub const REGION_ID: &str = "region_id";
pub const RESULT_TYPE: &str = "result";

lazy_static! {
    /// The elapsed time of handling a request in the region_server.
    pub static ref HANDLE_REGION_REQUEST_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_datanode_handle_region_request_elapsed",
        "datanode handle region request elapsed",
        &[REGION_REQUEST_TYPE]
    )
    .unwrap();
    /// The number of rows in region request received by region server, labeled with request type.
    pub static ref REGION_CHANGED_ROW_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_region_changed_row_count",
        "datanode region changed row count",
        &[REGION_REQUEST_TYPE]
    )
    .unwrap();
    /// The elapsed time since the last received heartbeat.
    pub static ref LAST_RECEIVED_HEARTBEAT_ELAPSED: IntGauge = register_int_gauge!(
        "greptime_last_received_heartbeat_lease_elapsed",
        "last received heartbeat lease elapsed",
    )
    .unwrap();
    /// The elapsed time since the last sent heartbeat.
    pub static ref LAST_SENT_HEARTBEAT_ELAPSED: IntGauge = register_int_gauge!(
        "greptime_last_sent_heartbeat_lease_elapsed",
        "last sent heartbeat lease elapsed",
    )
    .unwrap();
    /// Time between successful enqueues of periodic and requested region reports.
    pub static ref HEARTBEAT_REGION_REPORT_INTERVAL: Histogram = register_histogram!(
        "greptime_datanode_heartbeat_region_report_interval_seconds",
        "Seconds between successful region report enqueues, excluding mailbox messages and reconnect probes",
        vec![0.1, 1.0, 2.0, 3.0, 3.5, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 30.0, 60.0, 120.0],
    )
    .unwrap();

    pub static ref HEARTBEAT_STAGE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_datanode_heartbeat_stage_duration_seconds",
        "Wall time of individual datanode heartbeat stages in seconds",
        &["stage"],
        vec![0.001, 0.01, 0.1, 0.5, 1.0, 2.0, 3.0, 4.0, 6.0, 8.0, 10.0, 15.0, 30.0, 60.0, 120.0],
    )
    .unwrap();

    pub static ref HEARTBEAT_STORAGE_STATS_SNAPSHOT_TIMESTAMP: IntGauge = register_int_gauge!(
        "greptime_datanode_heartbeat_storage_stats_snapshot_timestamp_seconds",
        "Unix timestamp in seconds when the last completed round of storage statistics collection began, or zero before the first completed round",
    )
    .unwrap();
    pub static ref LEASE_EXPIRED_REGION: IntGaugeVec = register_int_gauge_vec!(
        "greptime_lease_expired_region",
        "lease expired region",
        &[REGION_ID]
    )
    .unwrap();
    /// The received region leases via heartbeat.
    pub static ref HEARTBEAT_REGION_LEASES: IntGaugeVec = register_int_gauge_vec!(
        "greptime_heartbeat_region_leases",
        "received region leases via heartbeat",
        &[REGION_ROLE]
    )
    .unwrap();
    /// The number of heartbeats send by datanode.
    pub static ref HEARTBEAT_SENT_COUNT: IntCounter = register_int_counter!(
        "greptime_datanode_heartbeat_send_count",
        "datanode heartbeat sent",
    )
    .unwrap();
    /// The number of heartbeats received by datanode, labeled with result type.
    pub static ref HEARTBEAT_RECV_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_heartbeat_recv_count",
        "datanode heartbeat received",
        &[RESULT_TYPE]
    )
    .unwrap();

    /// Total count of failed region server requests.
    pub static ref REGION_SERVER_REQUEST_FAILURE_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_region_request_fail_count",
        "failed region server requests count",
        &[REGION_REQUEST_TYPE]
    )
    .unwrap();

    /// Ingest-task join failures, labeled by request type and reason (`panic` or `cancelled`).
    /// Counts tasks, not write entries: a failed task can leave entry outcomes unknown.
    pub static ref INGEST_TASK_FAILURES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_ingest_task_failures_total",
        "Ingest-task join failures, not failed write entries",
        &[REGION_REQUEST_TYPE, "reason"]
    )
    .unwrap();

    /// Failed region open attempts, including individual and batch requests.
    /// Counts every request in an engine group when no individual results are available.
    /// Failed retries count separately; explicitly ignored missing regions do not count.
    pub static ref REGION_OPEN_FAILURES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_region_open_failures_total",
        "Failed region open attempts, including retries and all requests in failed engine groups, excluding ignored missing regions",
        &["engine", "status_code"]
    )
    .unwrap();

    /// Total count of failed insert requests to region server, labeled with request
    /// type and status code.
    pub static ref REGION_SERVER_INSERT_FAIL_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_region_failed_insert_count",
        "failed region server insert requests count",
        &[REGION_REQUEST_TYPE, REGION_REQUEST_CODE]
    )
    .unwrap();

    /// Remote dynamic filter update processing outcomes, labeled with the outcome.
    pub static ref REMOTE_DYN_FILTER_UPDATE_OUTCOME_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_remote_dyn_filter_update_outcome_total",
        "remote dynamic filter update processing outcomes",
        &["result"]
    )
    .unwrap();

    /// Remote dynamic filter update drops, labeled with drop reason.
    pub static ref REMOTE_DYN_FILTER_UPDATE_DROP_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_remote_dyn_filter_update_drop_total",
        "remote dynamic filter update drops by reason",
        &["reason"]
    )
    .unwrap();

    /// Remote dynamic filter unregister outcomes, labeled with the outcome.
    pub static ref REMOTE_DYN_FILTER_UNREGISTER_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_datanode_remote_dyn_filter_unregister_total",
        "remote dynamic filter unregister outcomes",
        &["result"]
    )
    .unwrap();

    /// Current count of live remote dynamic filter registrations.
    pub static ref REMOTE_DYN_FILTER_REGISTRY_ENTRIES: IntGauge = register_int_gauge!(
        "greptime_datanode_remote_dyn_filter_registry_entries",
        "live remote dynamic filter registrations",
    )
    .unwrap();

    /// Remote dynamic filter accepted update payload bytes received.
    pub static ref REMOTE_DYN_FILTER_PAYLOAD_BYTES: Histogram = register_histogram!(
        "greptime_datanode_remote_dyn_filter_payload_bytes",
        "remote dynamic filter accepted update payload bytes received",
        vec![
            128.0, 256.0, 512.0, 1024.0, 2048.0, 4096.0, 8192.0, 16384.0, 32768.0,
            65536.0, 131072.0, 262144.0, 524288.0,
        ]
    )
    .unwrap();
}
