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

/// Persisted Authority Head format version supporting WAL batch commit tails (v2).
pub(crate) const HEAD_FORMAT_VERSION_V2: u32 = 2;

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

/// Validated reference to an immutable WAL batch object reachable from a v2 [`AuthorityHead`].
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
        // Enforce non-zero coordinates/length and canonical lowercase hex once at construction
        // so invalid references cannot exist in memory and PartialEq matches canonical digests.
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

/// Commit history tail `(committed_sequence, last_batch)` persisted in a v2 [`AuthorityHead`].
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

/// Versioned persisted Authority Head payload (v1 and v2). Lease deadline is diagnostic only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorityHead {
    pub format_version: u32,
    pub owner: Option<NodeIdentity>,
    epoch: u64,
    pub lease_deadline_ms: u64,
    write_seq: u64,
    commit_tail: Option<CommitTail>,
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
            commit_tail: None,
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
        match self.format_version {
            HEAD_FORMAT_VERSION if self.commit_tail.is_none() => Ok(()),
            HEAD_FORMAT_VERSION => error::AuthorityInvalidHeadSnafu {
                reason: "v1 Head must not contain a commit tail",
            }
            .fail(),
            HEAD_FORMAT_VERSION_V2 => self
                .commit_tail
                .as_ref()
                .context(error::AuthorityInvalidHeadSnafu {
                    reason: "v2 Head requires committed_sequence and last_batch",
                })?
                .validate_epoch(self.epoch),
            version => error::AuthorityVersionSnafu { version }.fail(),
        }
    }

    /// Returns the logical epoch in this payload.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Returns the Head mutation write sequence in this payload.
    pub fn write_seq(&self) -> u64 {
        self.write_seq
    }

    /// Returns the v2 commit tail, or `None` for a v1 Head.
    pub(crate) fn commit_tail(&self) -> Option<&CommitTail> {
        self.commit_tail.as_ref()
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
        if self.format_version != HEAD_FORMAT_VERSION_V2 {
            return error::AuthorityRejectedSnafu {
                reason: "commit tail requires Authority Head format_version 2",
            }
            .fail();
        }
        self.commit_tail = Some(tail);
        self.validate()?;
        Ok(self)
    }

    /// Explicitly transitions an unowned v1 Head to v2 with an empty commit tail `(0, null)`,
    /// preserving `epoch` and remaining election fields while incrementing `write_seq`.
    pub(crate) fn upgrade_to_v2(&self) -> Result<Self> {
        if self.format_version != HEAD_FORMAT_VERSION {
            return error::AuthorityRejectedSnafu {
                reason: "Authority Head is not format_version 1",
            }
            .fail();
        }
        self.validate()?;
        if self.owner.is_some() {
            return error::AuthorityRejectedSnafu {
                reason: "Authority Head owner must be null before format upgrade",
            }
            .fail();
        }
        let mut next = self.clone().with_next_write_seq()?;
        next.format_version = HEAD_FORMAT_VERSION_V2;
        next.commit_tail = Some(CommitTail::empty());
        Ok(next)
    }

    /// Checks commit history across snapshots ordered by `write_seq`, allowing skipped writes.
    pub(crate) fn check_commit_history(
        &self,
        later: &Self,
    ) -> std::result::Result<(), &'static str> {
        if self.write_seq == later.write_seq {
            if self.format_version != later.format_version || self.commit_tail != later.commit_tail
            {
                return Err("Head format or commit tail changed at the same write_seq");
            }
            return Ok(());
        }
        if later.format_version < self.format_version {
            return Err("Head downgraded format version");
        }
        let prev_seq = self
            .commit_tail
            .as_ref()
            .map_or(0, CommitTail::committed_sequence);
        let curr_seq = later
            .commit_tail
            .as_ref()
            .map_or(0, CommitTail::committed_sequence);
        let commits = curr_seq
            .checked_sub(prev_seq)
            .ok_or("Head committed_sequence moved backward")?;

        // Each takeover, upgrade and commit needs a separate Head write. SnapshotFloor
        // handles a regressing epoch as a snapshot error, outside this write budget.
        if let Some(takeovers) = later.epoch.checked_sub(self.epoch) {
            let upgrade = u64::from(later.format_version > self.format_version);
            later
                .write_seq
                .checked_sub(self.write_seq)
                .and_then(|writes| writes.checked_sub(takeovers))
                .and_then(|writes| writes.checked_sub(upgrade))
                .and_then(|writes| writes.checked_sub(commits))
                .ok_or("Head write_seq cannot cover takeovers, format upgrade and commits")?;
        }
        let prev_batch = self.commit_tail.as_ref().and_then(CommitTail::last_batch);
        let curr_batch = later.commit_tail.as_ref().and_then(CommitTail::last_batch);
        if commits == 0 {
            if prev_batch != curr_batch {
                return Err("Head last_batch conflicts at the same committed_sequence");
            }
            return Ok(());
        }
        // Only an owned v2 Head can publish another batch without a takeover.
        let Some(batch) = curr_batch else {
            return Err("Head missing last_batch for non-zero committed_sequence");
        };
        let requires_takeover = self.format_version == HEAD_FORMAT_VERSION || self.owner.is_none();
        if batch.epoch() < self.epoch
            || (requires_takeover && batch.epoch() == self.epoch)
            || batch.epoch() > later.epoch
        {
            return Err("Head published batch from an ended or future epoch");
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
        let field_count = if head.commit_tail.is_some() { 7 } else { 5 };
        let mut state = serializer.serialize_struct("AuthorityHead", field_count)?;
        state.serialize_field("format_version", &head.format_version)?;
        state.serialize_field("owner", &head.owner)?;
        state.serialize_field("epoch", &head.epoch)?;
        state.serialize_field("lease_deadline_ms", &head.lease_deadline_ms)?;
        state.serialize_field("write_seq", &head.write_seq)?;
        if let Some(tail) = &head.commit_tail {
            state.serialize_field("committed_sequence", &tail.committed_sequence())?;
            state.serialize_field("last_batch", &tail.last_batch)?;
        }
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
    // Serde normally treats a missing Option as None. The protocol requires owner to
    // be present while still allowing its value to be null.
    #[serde(deserialize_with = "required_owner")]
    owner: Option<NodeIdentity>,
    epoch: u64,
    lease_deadline_ms: u64,
    write_seq: u64,
    #[serde(default)]
    committed_sequence: WireField<u64>,
    #[serde(default)]
    last_batch: WireField<Option<RawBatchRef>>,
}

impl TryFrom<AuthorityHeadWire> for AuthorityHead {
    type Error = crate::error::Error;

    fn try_from(wire: AuthorityHeadWire) -> Result<Self> {
        let commit_tail = match wire.format_version {
            HEAD_FORMAT_VERSION => {
                if !wire.committed_sequence.is_missing() || !wire.last_batch.is_missing() {
                    return error::AuthorityInvalidHeadSnafu {
                        reason: "v1 Head must not contain commit tail fields",
                    }
                    .fail();
                }
                None
            }
            HEAD_FORMAT_VERSION_V2 => {
                let (WireField::Present(committed_sequence), WireField::Present(raw_batch)) =
                    (wire.committed_sequence, wire.last_batch)
                else {
                    return error::AuthorityInvalidHeadSnafu {
                        reason: "v2 Head requires committed_sequence and last_batch",
                    }
                    .fail();
                };
                let last_batch = raw_batch
                    .map(|raw| BatchRef::new(raw.sequence, raw.epoch, raw.length, raw.sha256))
                    .transpose()?;
                Some(CommitTail::new(committed_sequence, last_batch)?)
            }
            version => return error::AuthorityVersionSnafu { version }.fail(),
        };
        let head = Self {
            format_version: wire.format_version,
            owner: wire.owner,
            epoch: wire.epoch,
            lease_deadline_ms: wire.lease_deadline_ms,
            write_seq: wire.write_seq,
            commit_tail,
        };
        head.validate()?;
        Ok(head)
    }
}

/// Distinguishes an omitted JSON key from an explicit `null` or typed value.
#[derive(Default)]
enum WireField<T> {
    #[default]
    Missing,
    Present(T),
}

impl<T> WireField<T> {
    fn is_missing(&self) -> bool {
        matches!(self, Self::Missing)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for WireField<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        T::deserialize(deserializer).map(Self::Present)
    }
}

fn required_owner<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<NodeIdentity>, D::Error> {
    Option::deserialize(deserializer)
}

fn is_sha256_lower_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}
