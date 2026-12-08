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

mod backend;
pub mod log_store;

use std::sync::Arc;

pub use backend::RaftEngineBackend;
pub use raft_engine::Config;
use raft_engine::Engine;
use snafu::ResultExt;
use store_api::logstore::entry::{Entry, NaiveEntry};
use store_api::logstore::provider::Provider;
use store_api::storage::RegionId;

use crate::error::{JoinSnafu, Result};
use crate::raft_engine::protos::EntryImpl;

/// prost-generated bindings for `proto/logstore.proto` (see `build.rs`).
pub mod protos {
    include!(concat!(env!("OUT_DIR"), "/protos/logstore.rs"));
}

/// Drops `engine` on a blocking thread, as that blocks: dropping the last reference joins the
/// engine's threads and trims and syncs the active log file, which is what closes it.
///
/// No `Engine::sync` before: on raft-engine 0.4.2 it writes an empty batch, which returns before
/// the fsync (see `durable_sync`).
pub(crate) async fn close_engine(engine: Arc<Engine>) -> Result<()> {
    common_runtime::spawn_blocking_global(move || drop(engine))
        .await
        .context(JoinSnafu)
}

impl EntryImpl {
    pub fn create(id: u64, ns: u64, data: Vec<u8>) -> Self {
        Self {
            id,
            namespace_id: ns,
            data,
        }
    }
}

impl From<EntryImpl> for Entry {
    fn from(
        EntryImpl {
            id,
            namespace_id,
            data,
            ..
        }: EntryImpl,
    ) -> Self {
        Entry::Naive(NaiveEntry {
            provider: Provider::raft_engine_provider(namespace_id),
            region_id: RegionId::from_u64(namespace_id),
            entry_id: id,
            data,
        })
    }
}

/// Total size of the raft-engine log files in `dir`.
///
/// raft-engine preallocates the active log file ahead of the writes, where the platform and
/// file system support it, and only trims that tail when the engine is closed.
#[cfg(test)]
pub(crate) fn log_files_size(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "raftlog"))
        .map(|path| std::fs::metadata(path).unwrap().len())
        .sum()
}

/// Size above which the log files are taken to still hold the tail raft-engine preallocates
/// for the active file. This is a detection threshold, below the 2 MiB raft-engine actually
/// allocates, not that allocation size.
#[cfg(test)]
pub(crate) const PREALLOCATION_THRESHOLD: u64 = 1024 * 1024;

#[cfg(test)]
mod wire_compat_tests {
    use prost::Message as _;

    use super::protos::{EntryImpl, LogStoreState, NamespaceImpl};

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    /// Wire format captured from the rust-protobuf 2.28 encoder that preceded prost, so
    /// raft logs and namespace records written by older binaries stay readable (and
    /// vice versa for a rollback).
    #[test]
    fn entry_impl_encoding_matches_rust_protobuf() {
        let cases = [
            (EntryImpl::default(), ""),
            (
                EntryImpl {
                    id: 1,
                    namespace_id: 1,
                    data: b"1".to_vec(),
                },
                "080110011a0131",
            ),
            (
                EntryImpl {
                    id: 300,
                    ..Default::default()
                },
                "08ac02",
            ),
            (
                EntryImpl {
                    namespace_id: 5,
                    ..Default::default()
                },
                "1005",
            ),
            (
                EntryImpl {
                    data: vec![0, 1, 2, 255],
                    ..Default::default()
                },
                "1a04000102ff",
            ),
        ];
        for (entry, expected) in cases {
            let expected = hex(expected);
            assert_eq!(entry.encode_to_vec(), expected);
            assert_eq!(EntryImpl::decode(expected.as_slice()).unwrap(), entry);
        }

        let max = EntryImpl {
            id: u64::MAX,
            namespace_id: 12_345_678_901_234_567_890,
            data: vec![b'x'; 4096],
        };
        let mut expected = hex("08ffffffffffffffffff0110d295fcd8ceb1aaaaab011a8020");
        expected.extend(std::iter::repeat_n(b'x', 4096));
        assert_eq!(max.encode_to_vec(), expected);
        assert_eq!(EntryImpl::decode(expected.as_slice()).unwrap(), max);
    }

    /// The decoder stays permissive for valid but non-canonical input: fields in any
    /// order, explicit proto3 defaults, and unknown fields (skipped by wire type) all
    /// decode, so entries written by a different conforming encoder remain readable.
    #[test]
    fn entry_impl_decoder_accepts_non_canonical_encodings() {
        // Field 2 before field 1.
        let reordered = EntryImpl::decode(hex("1005082a").as_slice()).unwrap();
        assert_eq!(
            reordered,
            EntryImpl {
                id: 42,
                namespace_id: 5,
                data: vec![]
            }
        );

        // Explicit zero values for every field.
        let explicit_defaults = EntryImpl::decode(hex("080010001a00").as_slice()).unwrap();
        assert_eq!(explicit_defaults, EntryImpl::default());

        // An unknown field (tag 2047, varint) before the known ones.
        let with_unknown = EntryImpl::decode(hex("f87f01087b1001").as_slice()).unwrap();
        assert_eq!(
            with_unknown,
            EntryImpl {
                id: 123,
                namespace_id: 1,
                data: vec![]
            }
        );
    }

    #[test]
    fn namespace_and_state_encoding_match_rust_protobuf() {
        let zero = NamespaceImpl::default();
        assert_eq!(zero.encode_to_vec(), b"");

        let id42 = NamespaceImpl { id: 42 };
        assert_eq!(id42.encode_to_vec(), hex("082a"));
        assert_eq!(NamespaceImpl::decode(hex("082a").as_slice()).unwrap(), id42);

        let max = NamespaceImpl { id: u64::MAX };
        assert_eq!(max.encode_to_vec(), hex("08ffffffffffffffffff01"));

        let state = LogStoreState {
            last_index: 1 << 20,
        };
        assert_eq!(state.encode_to_vec(), hex("08808040"));
    }
}
