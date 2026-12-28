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

//! Export V2 module.
//!
//! This module provides the V2 implementation of database export functionality,
//! featuring:
//! - JSON-based schema export (version-agnostic)
//! - Manifest-based snapshot management
//! - Support for multiple storage backends (S3, OSS, GCS, Azure Blob, local FS)
//! - Resume capability for interrupted exports
//!
//! # Example
//!
//! ```bash
//! # Export schema only
//! greptime cli data export-v2 create \
//!   --addr 127.0.0.1:4000 \
//!   --to file:///tmp/snapshot \
//!   --schema-only
//!
//! # Export with time range
//! greptime cli data export-v2 create \
//!   --addr 127.0.0.1:4000 \
//!   --to s3://bucket/snapshots/prod-20250101 \
//!   --start-time 2025-01-01T00:00:00Z \
//!   --end-time 2025-01-31T23:59:59Z
//!
//! # Create a snapshot, or bring it up to date
//! greptime cli data export-v2 create \
//!   --addr 127.0.0.1:4000 \
//!   --to s3://bucket/snapshots/prod \
//!   --start-time 2025-01-01T00:00:00Z \
//!   --chunk-time-window 1h \
//!   --incremental
//! ```
//!
//! `--incremental` writes version-3 snapshots. Each run extends the snapshot to
//! `--end-time` and exports the chunks again that received data since the previous
//! run. Nothing changes for readers until the run is published in one manifest
//! write. An interrupted run is finished by the next one.
//!
//! `--pack-metric-data` enables shared Metric physical scans for Parquet
//! and writes version-2 packed snapshots.
//! Use an endpoint whose frontends all support packed export.
//! Resume reads the layout from the existing manifest.
//! This requires the server packed-export capability; schema-only exports remain version 1.
//! The command checks the server capability before modifying the snapshot.
//! Each snapshot path belongs to one export task. Resume requires stable source
//! schemas/data and confirmation that the previous export and storage writes ended;
//! an HTTP timeout does not establish that. Only unfinished chunks are cleaned and
//! rerun. Resume retains the snapshot version/layout and completed chunks.

mod chunker;
mod command;
mod coordinator;
pub(crate) mod data;
pub mod detect;
pub mod error;
pub mod extractor;
pub mod incremental;
pub mod manifest;
mod pending;
pub mod plan;
mod run;
pub mod schema;
mod source_tables;
pub use command::ExportV2Command;

#[cfg(test)]
mod tests;
