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

use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use snafu::{OptionExt, ResultExt};
use uuid::Uuid;

use crate::error::{self, Result};

/// Initial persisted Authority Head format version (v1).
pub const HEAD_FORMAT_VERSION: u32 = 1;

/// A process identity, generated once at startup and retained by the caller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIdentity {
    pub addr: String,
    pub incarnation_id: Uuid,
}

impl NodeIdentity {
    /// Creates a fresh process incarnation, even when the address is reused.
    pub fn new(addr: String) -> Self {
        Self {
            addr,
            incarnation_id: Uuid::new_v4(),
        }
    }
}

/// Validated reference to an immutable WAL batch object reachable from an [`AuthorityHead`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct BatchRef {
    sequence: u64,
    epoch: u64,
    length: u64,
    sha256: String,
}

impl BatchRef {
    /// Creates a validated reference to an immutable WAL batch object.
    pub(crate) fn new(sequence: u64, epoch: u64, length: u64, sha256: String) -> Result<Self> {
        // Construction requires non-zero sequence, epoch, and length. Lowercase hexadecimal
        // encoding gives each SHA-256 digest a single representation for equality checks.
        let invalid = if sequence == 0 {
            Some("last_batch sequence must be non-zero")
        } else if epoch == 0 {
            Some("last_batch epoch must be non-zero")
        } else if length == 0 {
            Some("last_batch length must be non-zero")
        } else if !is_sha256_lower_hex(&sha256) {
            Some("last_batch sha256 must be 64 lowercase hexadecimal characters")
        } else {
            None
        };
        if let Some(reason) = invalid {
            return error::AuthorityInvalidHeadSnafu { reason }.fail();
        }
        Ok(Self {
            sequence,
            epoch,
            length,
            sha256,
        })
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.sequence
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }
}

/// Commit history tail `(committed_sequence, last_batch)` persisted in an [`AuthorityHead`].
///
/// Stores only `last_batch` so `committed_sequence` and `last_batch.sequence` cannot diverge in memory.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct CommitTail {
    last_batch: Option<BatchRef>,
}

impl CommitTail {
    /// Returns the empty commit tail `(0, null)`.
    pub(crate) const fn empty() -> Self {
        Self { last_batch: None }
    }

    /// Builds a validated commit tail from `(committed_sequence, last_batch)`.
    pub(crate) fn new(committed_sequence: u64, last_batch: Option<BatchRef>) -> Result<Self> {
        match (committed_sequence, last_batch) {
            (0, None) => Ok(Self::empty()),
            (0, Some(_)) => error::AuthorityInvalidHeadSnafu {
                reason: "empty commit history requires committed_sequence 0 and null last_batch",
            }
            .fail(),
            (_, None) => error::AuthorityInvalidHeadSnafu {
                reason: "non-empty commit history requires last_batch",
            }
            .fail(),
            (sequence, Some(batch)) if batch.sequence() == sequence => Ok(Self {
                last_batch: Some(batch),
            }),
            _ => error::AuthorityInvalidHeadSnafu {
                reason: "last_batch sequence must equal committed_sequence",
            }
            .fail(),
        }
    }

    pub(crate) fn committed_sequence(&self) -> u64 {
        self.last_batch.as_ref().map_or(0, |batch| batch.sequence())
    }

    pub(crate) fn last_batch(&self) -> Option<&BatchRef> {
        self.last_batch.as_ref()
    }

    fn validate_epoch(&self, head_epoch: u64) -> Result<()> {
        if let Some(batch) = &self.last_batch
            && batch.epoch() > head_epoch
        {
            return error::AuthorityInvalidHeadSnafu {
                reason: "last_batch epoch cannot exceed Head epoch",
            }
            .fail();
        }
        Ok(())
    }
}

/// Persisted Authority Head payload. Lease deadline is diagnostic only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorityHead {
    pub format_version: u32,
    pub owner: Option<NodeIdentity>,
    epoch: u64,
    pub lease_deadline_ms: u64,
    write_seq: u64,
    commit_tail: CommitTail,
}

impl AuthorityHead {
    /// Empty v1 Head for explicit initialization of a new namespace.
    pub fn initial() -> Self {
        Self {
            format_version: HEAD_FORMAT_VERSION,
            owner: None,
            epoch: 0,
            lease_deadline_ms: 0,
            write_seq: 0,
            commit_tail: CommitTail::empty(),
        }
    }

    /// Validates protocol invariants once and encodes compact deterministic JSON.
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        serde_json::to_vec(&UncheckedHeadRef(self)).context(error::AuthorityFormatSnafu {
            operation: "encode",
        })
    }

    /// Decodes required fields, rejects unknown versions, and validates protocol invariants.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let wire: AuthorityHeadWire =
            serde_json::from_slice(bytes).context(error::AuthorityFormatSnafu {
                operation: "decode",
            })?;
        Self::try_from(wire)
    }

    fn validate(&self) -> Result<()> {
        if self.format_version != HEAD_FORMAT_VERSION {
            return error::AuthorityVersionSnafu {
                version: self.format_version,
            }
            .fail();
        }
        self.commit_tail.validate_epoch(self.epoch)?;
        // Even the first observation must be reachable from the empty Head.
        let resigned = self.epoch > 0 && self.owner.is_none();
        self.write_seq
            .checked_sub(self.epoch)
            .and_then(|writes| writes.checked_sub(self.commit_tail.committed_sequence()))
            .and_then(|writes| writes.checked_sub(u64::from(resigned)))
            .context(error::AuthorityInvalidHeadSnafu {
                reason: "Head write_seq cannot cover takeovers, commits and resignation",
            })?;
        Ok(())
    }

    /// Returns the logical epoch in this payload.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Returns the Head mutation write sequence in this payload.
    pub fn write_seq(&self) -> u64 {
        self.write_seq
    }

    pub(crate) fn commit_tail(&self) -> &CommitTail {
        &self.commit_tail
    }

    /// Returns a payload with its epoch advanced, rejecting overflow before mutation.
    pub fn with_next_epoch(mut self) -> Result<Self> {
        self.epoch = self
            .epoch
            .checked_add(1)
            .context(error::AuthorityOverflowSnafu { counter: "epoch" })?;
        Ok(self)
    }

    /// Returns a payload with its write sequence advanced, rejecting overflow.
    pub fn with_next_write_seq(mut self) -> Result<Self> {
        self.write_seq = self
            .write_seq
            .checked_add(1)
            .context(error::AuthorityOverflowSnafu {
                counter: "write_seq",
            })?;
        Ok(self)
    }

    #[cfg(test)]
    pub(crate) fn with_commit_tail_for_test(mut self, tail: CommitTail) -> Result<Self> {
        self.commit_tail = tail;
        self.validate()?;
        Ok(self)
    }

    /// Checks commit history across snapshots ordered by `write_seq`, allowing skipped writes.
    pub(crate) fn check_commit_history(
        &self,
        later: &Self,
    ) -> std::result::Result<(), &'static str> {
        if self.write_seq == later.write_seq {
            if self.commit_tail != later.commit_tail {
                return Err("Head commit tail changed at the same write_seq");
            }
            return Ok(());
        }
        if self.epoch == later.epoch && later.owner.is_some() && self.owner != later.owner {
            return Err("Head acquired or changed owner without a takeover");
        }
        let commits = later
            .commit_tail
            .committed_sequence()
            .checked_sub(self.commit_tail.committed_sequence())
            .ok_or("Head committed_sequence moved backward")?;

        // SnapshotFloor handles a regressing epoch as a snapshot error.
        if let Some(takeovers) = later.epoch.checked_sub(self.epoch) {
            // A term that had an owner can end unowned only through a separate resignation.
            let resigned = later.owner.is_none() && (self.owner.is_some() || takeovers > 0);
            later
                .write_seq
                .checked_sub(self.write_seq)
                .and_then(|writes| writes.checked_sub(takeovers))
                .and_then(|writes| writes.checked_sub(commits))
                .and_then(|writes| writes.checked_sub(u64::from(resigned)))
                .ok_or("Head write_seq cannot cover takeovers, commits and resignation")?;
        }
        if commits == 0 {
            if self.commit_tail != later.commit_tail {
                return Err("Head last_batch conflicts at the same committed_sequence");
            }
            return Ok(());
        }
        let batch = later
            .commit_tail
            .last_batch()
            .ok_or("Head missing last_batch")?;
        // A resigned term can no longer publish a batch.
        if batch.epoch() < self.epoch || (self.owner.is_none() && batch.epoch() == self.epoch) {
            return Err("Head published batch from an ended epoch");
        }
        Ok(())
    }
}

impl Serialize for AuthorityHead {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.validate().map_err(serde::ser::Error::custom)?;
        UncheckedHeadRef(self).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for AuthorityHead {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let wire = AuthorityHeadWire::deserialize(deserializer)?;
        Self::try_from(wire).map_err(serde::de::Error::custom)
    }
}

struct UncheckedHeadRef<'a>(&'a AuthorityHead);

impl Serialize for UncheckedHeadRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let head = self.0;
        let mut state = serializer.serialize_struct("AuthorityHead", 7)?;
        state.serialize_field("format_version", &head.format_version)?;
        state.serialize_field("owner", &head.owner)?;
        state.serialize_field("epoch", &head.epoch)?;
        state.serialize_field("lease_deadline_ms", &head.lease_deadline_ms)?;
        state.serialize_field("write_seq", &head.write_seq)?;
        state.serialize_field("committed_sequence", &head.commit_tail.committed_sequence())?;
        state.serialize_field("last_batch", &head.commit_tail.last_batch())?;
        state.end()
    }
}

#[derive(Deserialize)]
struct RawBatchRef {
    sequence: u64,
    epoch: u64,
    length: u64,
    sha256: String,
}

#[derive(Deserialize)]
struct AuthorityHeadWire {
    format_version: u32,
    #[serde(deserialize_with = "required_nullable")]
    owner: Option<NodeIdentity>,
    epoch: u64,
    lease_deadline_ms: u64,
    write_seq: u64,
    committed_sequence: u64,
    #[serde(deserialize_with = "required_nullable")]
    last_batch: Option<RawBatchRef>,
}

impl TryFrom<AuthorityHeadWire> for AuthorityHead {
    type Error = crate::error::Error;

    fn try_from(wire: AuthorityHeadWire) -> Result<Self> {
        let last_batch = wire
            .last_batch
            .map(|raw| BatchRef::new(raw.sequence, raw.epoch, raw.length, raw.sha256))
            .transpose()?;
        let head = Self {
            format_version: wire.format_version,
            owner: wire.owner,
            epoch: wire.epoch,
            lease_deadline_ms: wire.lease_deadline_ms,
            write_seq: wire.write_seq,
            commit_tail: CommitTail::new(wire.committed_sequence, last_batch)?,
        };
        head.validate()?;
        Ok(head)
    }
}

// Serde otherwise treats a missing Option field as an explicit null.
fn required_nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::deserialize(deserializer)
}

fn is_sha256_lower_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}
