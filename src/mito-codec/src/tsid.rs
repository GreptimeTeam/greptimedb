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

//! TSID of the metric-engine series identifier (`__tsid`).
//!
//! Two hashes exist and a region must use the one its stored keys were written with:
//! [`TsidHash::Fxhash`] is the FxHash algorithm of
//! [`crate::row_converter::TsidGenerator`], whose output must stay byte-identical
//! because it is already on disk; [`TsidHash::Xxh3`] is [`NarthexTsidGenerator`],
//! for Narthex regions only, which are free to change the id of a series.

use twox_hash::xxhash3_128::{DEFAULT_SECRET_LENGTH, RawHasher, SecretBuffer};

use crate::row_converter::TsidGenerator;

/// Default seed of the TSID hash.
///
/// Seed `0` leaves XXH3's secret equal to the crate's static default secret, so a generator
/// borrows those bytes instead of deriving and copying its own.
pub const DEFAULT_TSID_HASH_SEED: u64 = 0;

// [`xxh3_stream`] relies on the seed above keeping the static default secret that
// `SecretBuffer::default()` selects.
const _: () = assert!(DEFAULT_TSID_HASH_SEED == 0);

/// Terminator written after every label name and label value.
///
/// It cannot appear in a UTF-8 encoded value, so the preimage is unambiguous.
const TAG_TERMINATOR: u8 = 0xff;

/// XXH3-128 over the default secret, with only the stripe buffer held inline.
///
/// [`twox_hash::XxHash3_128`] keeps its secret in a `Box`, so its streaming methods need the
/// crate's `alloc` feature and allocate whenever a stream starts; [`RawHasher`] is the same
/// algorithm without the allocation. Its secret is a `&'static [u8; _]` because seed
/// [`DEFAULT_TSID_HASH_SEED`] uses the crate's static default secret unchanged, so a generator
/// only holds a pointer to it.
type Xxh3Stream = RawHasher<&'static [u8; DEFAULT_SECRET_LENGTH]>;

/// Creates an empty [`Xxh3Stream`].
fn xxh3_stream() -> Xxh3Stream {
    RawHasher::new(SecretBuffer::default())
}

/// Deterministic 64-bit TSID generator for Narthex regions.
///
/// The TSID is the low 64 bits of the XXH3-128 digest of the canonical preimage
/// `[label_name_hash: 8 LE bytes][value bytes, 0xff]*`, where `label_name_hash`
/// is [`NarthexTsidGenerator::label_name_hash`] over the same tag names. Rows and the
/// batch path build the same preimage, so one label set always yields one TSID.
///
/// The preimage is streamed into the hasher, so no label is copied into an intermediate
/// buffer.
#[derive(Clone)]
pub struct NarthexTsidGenerator {
    hasher: Xxh3Stream,
}

impl Default for NarthexTsidGenerator {
    fn default() -> Self {
        Self {
            hasher: xxh3_stream(),
        }
    }
}

impl NarthexTsidGenerator {
    /// Computes the metric TSID from non-null tags sorted by name, retaining empty values.
    pub fn from_sorted_tags<'a>(tags: impl Iterator<Item = (&'a str, &'a str)> + Clone) -> u64 {
        let mut names = Self::default();
        for (name, _) in tags.clone() {
            names.write_str(name);
        }
        let mut values = Self::new(names.finish());
        for (_, value) in tags {
            values.write_str(value);
        }
        values.finish()
    }

    /// Creates a generator seeded with a precomputed label-name hash.
    pub fn new(label_name_hash: u64) -> Self {
        let mut generator = Self::default();
        generator.hasher.write(&label_name_hash.to_le_bytes());
        generator
    }

    /// Writes a label name or value into the TSID hash stream.
    pub fn write_str(&mut self, value: &str) {
        self.hasher.write(value.as_bytes());
        self.hasher.write(&[TAG_TERMINATOR]);
    }

    /// Returns the finished 64-bit TSID hash.
    pub fn finish(&mut self) -> u64 {
        self.hasher.finish_128() as u64
    }

    /// Computes the hash of the tag names, which must be sorted by name.
    pub fn label_name_hash<'a>(names: impl Iterator<Item = &'a str>) -> u64 {
        let mut generator = Self::default();
        for name in names {
            generator.write_str(name);
        }
        generator.finish()
    }
}

/// The hash that turns a label set into a `__tsid`.
///
/// The variant is a property of the region the key is stored in, never of the write
/// request: read it from the opened region's effective SST format, so that a series
/// keeps the identity of the keys already on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TsidHash {
    /// FxHash, the algorithm of every storage format except Narthex.
    Fxhash,
    /// XXH3-128 low 64 bits, the algorithm of Narthex.
    Xxh3,
}

impl TsidHash {
    /// Every hash, so callers can cover all of them without listing them again.
    pub const ALL: [TsidHash; 2] = [TsidHash::Fxhash, TsidHash::Xxh3];

    /// Returns the hash selected by a `sst_format` region option value.
    ///
    /// Only the exact `"narthex"` value selects Narthex; every other value, including a
    /// missing one, keeps FxHash - the same rule the metric engine applies when it
    /// normalizes the option of a new data region.
    pub fn from_sst_format(sst_format: Option<&str>) -> Self {
        if sst_format == Some("narthex") {
            Self::Xxh3
        } else {
            Self::Fxhash
        }
    }

    /// Computes the digest of the tag names, which must be sorted by name.
    pub fn label_name_hash<'a>(self, names: impl Iterator<Item = &'a str>) -> u64 {
        match self {
            Self::Fxhash => {
                let mut generator = TsidGenerator::default();
                for name in names {
                    generator.write_str(name);
                }
                generator.finish()
            }
            Self::Xxh3 => NarthexTsidGenerator::label_name_hash(names),
        }
    }

    /// Computes the metric TSID from non-null tags sorted by name, retaining empty values.
    pub fn tsid_from_sorted_tags<'a>(
        self,
        tags: impl Iterator<Item = (&'a str, &'a str)> + Clone,
    ) -> u64 {
        match self {
            Self::Fxhash => TsidGenerator::from_sorted_tags(tags),
            Self::Xxh3 => NarthexTsidGenerator::from_sorted_tags(tags),
        }
    }

    /// Starts a builder that reuses its buffer across label sets.
    pub fn builder(self) -> TsidBuilder {
        TsidBuilder::new(self)
    }
}

/// A streaming TSID preimage over one of the [`TsidHash`] algorithms.
///
/// Writing label names and finishing yields their digest; restarting from that digest and
/// writing the values yields the TSID. Rows with and without null labels therefore build
/// the same preimage for the same label set.
pub enum TsidBuilder {
    /// FxHash, the algorithm of every storage format except Narthex.
    Fxhash(TsidGenerator),
    /// XXH3-128 low 64 bits, the algorithm of Narthex.
    ///
    /// Boxed because the XXH3 streaming state, with its stripe buffer and accumulators,
    /// is hundreds of bytes while the FxHash state is 8 bytes, and one builder serves a
    /// whole request.
    Xxh3(Box<NarthexTsidGenerator>),
}

impl TsidBuilder {
    /// Starts an empty builder: what is written first is hashed as label names.
    pub fn new(hash: TsidHash) -> Self {
        match hash {
            TsidHash::Fxhash => Self::Fxhash(TsidGenerator::default()),
            TsidHash::Xxh3 => Self::Xxh3(Box::default()),
        }
    }

    /// Resets the builder so it can hash the next label set.
    pub fn clear(&mut self) {
        match self {
            Self::Fxhash(generator) => *generator = TsidGenerator::default(),
            Self::Xxh3(generator) => **generator = NarthexTsidGenerator::default(),
        }
    }

    /// Restarts the preimage from a precomputed label-name digest.
    pub fn start_with_label_name_hash(&mut self, label_name_hash: u64) {
        match self {
            Self::Fxhash(generator) => *generator = TsidGenerator::new(label_name_hash),
            Self::Xxh3(generator) => **generator = NarthexTsidGenerator::new(label_name_hash),
        }
    }

    /// Writes a label name or value into the TSID hash stream.
    pub fn write_str(&mut self, value: &str) {
        match self {
            Self::Fxhash(generator) => generator.write_str(value),
            Self::Xxh3(generator) => generator.write_str(value),
        }
    }

    /// Returns the hash this builder computes.
    pub fn hash(&self) -> TsidHash {
        match self {
            Self::Fxhash(_) => TsidHash::Fxhash,
            Self::Xxh3(_) => TsidHash::Xxh3,
        }
    }

    /// Returns the digest of what has been written since the last restart.
    pub fn finish(&mut self) -> u64 {
        match self {
            Self::Fxhash(generator) => generator.finish(),
            Self::Xxh3(generator) => generator.finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tsid_of(tags: &[(&str, &str)]) -> u64 {
        NarthexTsidGenerator::from_sorted_tags(tags.iter().copied())
    }

    /// Expected values are computed outside this crate, by `xxhash-rust` 0.8, from the
    /// documented preimage - not by the code under test.
    #[test]
    fn test_tsid_golden_values() {
        assert_eq!(
            NarthexTsidGenerator::label_name_hash(["a", "b"].into_iter()),
            16247313224929759380
        );
        assert_eq!(
            NarthexTsidGenerator::label_name_hash(["host"].into_iter()),
            7121420842781799864
        );
        assert_eq!(tsid_of(&[("a", "1"), ("b", "2")]), 9337078748571897470);
        assert_eq!(tsid_of(&[("host", "host1")]), 15516872822302840535);
    }

    /// The streamed digest equals the one-shot digest of the same preimage, across the
    /// lengths where XXH3 switches between its small and its striped paths.
    #[test]
    fn test_tsid_stream_matches_oneshot() {
        for len in [0, 1, 200, 240, 241, 255, 256, 257, 512, 700] {
            let value = "v".repeat(len);
            let mut preimage = NarthexTsidGenerator::label_name_hash(["host"].into_iter())
                .to_le_bytes()
                .to_vec();
            preimage.extend_from_slice(value.as_bytes());
            preimage.push(TAG_TERMINATOR);

            assert_eq!(
                tsid_of(&[("host", value.as_str())]),
                twox_hash::XxHash3_128::oneshot_with_seed(DEFAULT_TSID_HASH_SEED, &preimage) as u64,
                "value of {len} bytes"
            );
        }
    }

    #[test]
    fn test_tsid_distinguishes_label_sets() {
        let tags = [("a", "1"), ("b", "2")];
        assert_ne!(tsid_of(&tags), tsid_of(&[("a", "1")]));
        assert_ne!(
            tsid_of(&tags),
            tsid_of(&[("a", "1"), ("b", "2"), ("c", "")])
        );
        assert_ne!(
            tsid_of(&[("a", "1"), ("b", "2")]),
            tsid_of(&[("a", "1"), ("b", "3")])
        );
        assert_ne!(
            NarthexTsidGenerator::label_name_hash(["a", "b"].into_iter()),
            NarthexTsidGenerator::label_name_hash(["ab"].into_iter())
        );
    }

    /// Only the exact `narthex` option value selects the new hash.
    #[test]
    fn test_tsid_hash_from_sst_format() {
        assert_eq!(TsidHash::from_sst_format(Some("narthex")), TsidHash::Xxh3);
        for other in [
            None,
            Some("flat"),
            Some("primary_key"),
            Some("Narthex"),
            Some(" narthex"),
            Some(""),
        ] {
            assert_eq!(
                TsidHash::from_sst_format(other),
                TsidHash::Fxhash,
                "{other:?}"
            );
        }
    }

    /// The FxHash variant still produces the ids a pre-Narthex release wrote.
    #[test]
    fn test_tsid_hash_fxhash_matches_stored_values() {
        assert_eq!(
            TsidHash::Fxhash.tsid_from_sorted_tags([("host", "host1")].into_iter()),
            13882403126406556045
        );
        assert_eq!(
            TsidHash::Fxhash.tsid_from_sorted_tags([("host", "host2")].into_iter()),
            7947983149541006936
        );
        assert_eq!(
            TsidHash::Fxhash.tsid_from_sorted_tags([("job", "job1")].into_iter()),
            6248409809737953425
        );
        assert_eq!(
            TsidHash::Fxhash.tsid_from_sorted_tags([("job", "job2")].into_iter()),
            12867770218286207316
        );
    }
}
