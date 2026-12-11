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

use crate::row_converter::TsidGenerator;
use twox_hash::XxHash3_128;

/// Default seed of the TSID hash.
pub const DEFAULT_TSID_HASH_SEED: u64 = 0;

/// Terminator written after every label name and label value.
///
/// It cannot appear in a UTF-8 encoded value, so the preimage is unambiguous.
const TAG_TERMINATOR: u8 = 0xff;

/// Deterministic 64-bit TSID generator for Narthex regions.
///
/// The TSID is the low 64 bits of the XXH3-128 digest of the canonical preimage
/// `[label_name_hash: 8 LE bytes][value bytes, 0xff]*`, where `label_name_hash`
/// is [`NarthexTsidGenerator::label_name_hash`] over the same tag names. Rows and the
/// batch path build the same preimage, so one label set always yields one TSID.
#[derive(Debug, Clone, Default)]
pub struct NarthexTsidGenerator {
    preimage: Vec<u8>,
}

impl NarthexTsidGenerator {
    /// Creates a generator with an empty preimage.
    pub fn new() -> Self {
        Self::default()
    }

    /// Empties the preimage and keeps the allocated buffer.
    pub fn clear(&mut self) {
        self.preimage.clear();
    }

    /// Restarts the preimage with a precomputed label-name hash.
    pub fn start_with_label_name_hash(&mut self, label_name_hash: u64) {
        self.clear();
        self.preimage
            .extend_from_slice(&label_name_hash.to_le_bytes());
    }

    /// Writes a label name or value into the TSID hash stream.
    pub fn write_str(&mut self, value: &str) {
        self.preimage.extend_from_slice(value.as_bytes());
        self.preimage.push(TAG_TERMINATOR);
    }

    /// Returns the finished TSID.
    pub fn finish(&self) -> u64 {
        XxHash3_128::oneshot_with_seed(DEFAULT_TSID_HASH_SEED, &self.preimage) as u64
    }

    /// Computes the hash of the tag names, which must be sorted by name.
    pub fn label_name_hash<'a>(names: impl Iterator<Item = &'a str>) -> u64 {
        let mut generator = Self::new();
        for name in names {
            generator.write_str(name);
        }
        generator.finish()
    }

    /// Computes the metric TSID from non-null tags sorted by name, retaining empty values.
    pub fn from_sorted_tags<'a>(tags: impl Iterator<Item = (&'a str, &'a str)> + Clone) -> u64 {
        let label_name_hash = Self::label_name_hash(tags.clone().map(|(name, _)| name));
        let mut generator = Self::new();
        generator.start_with_label_name_hash(label_name_hash);
        for (_, value) in tags {
            generator.write_str(value);
        }
        generator.finish()
    }
}

/// The hash that turns a label set into a `__tsid`.
///
/// The variant is a property of the region the key is stored in, never of the write
/// request: read it from the opened region's effective SST format, so that a series
/// keeps the identity of the keys already on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TsidHash {
    /// FxHash, the algorithm of every storage format except Narthex.
    #[default]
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

    /// Computes the metric TSID from a precomputed label-name digest and the non-null
    /// label values in name order.
    pub fn tsid_from_label_name_hash<'a>(
        self,
        label_name_hash: u64,
        values: impl Iterator<Item = &'a str>,
    ) -> u64 {
        let mut builder = TsidBuilder::new(self);
        builder.start_with_label_name_hash(label_name_hash);
        for value in values {
            builder.write_str(value);
        }
        builder.finish()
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
pub struct TsidBuilder(TsidBuilderInner);

enum TsidBuilderInner {
    Fxhash(TsidGenerator),
    Xxh3(NarthexTsidGenerator),
}

impl TsidBuilder {
    /// Starts an empty builder: what is written first is hashed as label names.
    pub fn new(hash: TsidHash) -> Self {
        match hash {
            TsidHash::Fxhash => Self(TsidBuilderInner::Fxhash(TsidGenerator::default())),
            TsidHash::Xxh3 => Self(TsidBuilderInner::Xxh3(NarthexTsidGenerator::new())),
        }
    }

    /// Resets the builder so it can hash the next label set.
    pub fn clear(&mut self) {
        match &mut self.0 {
            TsidBuilderInner::Fxhash(generator) => *generator = TsidGenerator::default(),
            TsidBuilderInner::Xxh3(generator) => generator.clear(),
        }
    }

    /// Restarts the preimage from a precomputed label-name digest.
    pub fn start_with_label_name_hash(&mut self, label_name_hash: u64) {
        match &mut self.0 {
            TsidBuilderInner::Fxhash(generator) => *generator = TsidGenerator::new(label_name_hash),
            TsidBuilderInner::Xxh3(generator) => {
                generator.start_with_label_name_hash(label_name_hash)
            }
        }
    }

    /// Writes a label name or value into the TSID hash stream.
    pub fn write_str(&mut self, value: &str) {
        match &mut self.0 {
            TsidBuilderInner::Fxhash(generator) => generator.write_str(value),
            TsidBuilderInner::Xxh3(generator) => generator.write_str(value),
        }
    }

    /// Returns the hash this builder computes.
    pub fn hash(&self) -> TsidHash {
        match &self.0 {
            TsidBuilderInner::Fxhash(_) => TsidHash::Fxhash,
            TsidBuilderInner::Xxh3(_) => TsidHash::Xxh3,
        }
    }

    /// Returns the digest of what has been written since the last restart.
    pub fn finish(&mut self) -> u64 {
        match &mut self.0 {
            TsidBuilderInner::Fxhash(generator) => generator.finish(),
            TsidBuilderInner::Xxh3(generator) => generator.finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tsid_of(tags: &[(&str, &str)]) -> u64 {
        NarthexTsidGenerator::from_sorted_tags(tags.iter().copied())
    }

    fn tsid_preimage(tags: &[(&str, &str)]) -> Vec<u8> {
        let label_name_hash =
            NarthexTsidGenerator::label_name_hash(tags.iter().map(|(name, _)| *name));
        let mut preimage = label_name_hash.to_le_bytes().to_vec();
        for (_, value) in tags {
            preimage.extend_from_slice(value.as_bytes());
            preimage.push(TAG_TERMINATOR);
        }
        preimage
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

    #[test]
    fn test_tsid_preimage_layout() {
        let tags = [("a", "1"), ("b", "2")];
        let digest = XxHash3_128::oneshot_with_seed(DEFAULT_TSID_HASH_SEED, &tsid_preimage(&tags));

        assert_eq!(tsid_of(&tags), digest as u64);
    }

    #[test]
    fn test_tsid_from_label_name_hash_matches_sorted_tags() {
        let tags = [("a", "1"), ("b", ""), ("c", "3")];
        let label_name_hash =
            NarthexTsidGenerator::label_name_hash(tags.iter().map(|(name, _)| *name));
        let mut generator = NarthexTsidGenerator::new();
        generator.start_with_label_name_hash(label_name_hash);
        for (_, value) in tags {
            generator.write_str(value);
        }

        assert_eq!(generator.finish(), tsid_of(&tags));
    }

    #[test]
    fn test_tsid_reused_generator_matches_fresh_one() {
        let mut generator = NarthexTsidGenerator::new();
        for tags in [
            vec![("host", "a"), ("region", "b")],
            vec![("host", "c")],
            vec![("host", "a"), ("region", "b")],
        ] {
            let expected = tsid_of(&tags);
            let label_name_hash =
                NarthexTsidGenerator::label_name_hash(tags.iter().map(|(name, _)| *name));
            generator.start_with_label_name_hash(label_name_hash);
            for (_, value) in &tags {
                generator.write_str(value);
            }
            assert_eq!(generator.finish(), expected);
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

    #[test]
    fn test_tsid_empty_tag_set() {
        let empty = NarthexTsidGenerator::label_name_hash([].into_iter());
        let mut generator = NarthexTsidGenerator::default();
        generator.start_with_label_name_hash(empty);

        assert_eq!(tsid_of(&[]), generator.finish());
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

    /// The variants are a real choice: one label set has one id per hash, and the builder API
    /// of both agrees with the one-shot functions.
    #[test]
    fn test_tsid_hashes_are_independent_and_buildable() {
        let label_sets: [&[(&str, &str)]; 4] = [
            &[("host", "host1")],
            &[("a", "1"), ("b", "2")],
            &[("a", "1"), ("b", "")],
            &[],
        ];
        for tags in label_sets {
            let fx = TsidHash::Fxhash.tsid_from_sorted_tags(tags.iter().copied());
            let narthex = TsidHash::Xxh3.tsid_from_sorted_tags(tags.iter().copied());
            assert_ne!(fx, narthex, "{tags:?}");
            for (hash, expected) in [(TsidHash::Fxhash, fx), (TsidHash::Xxh3, narthex)] {
                let name_hash = hash.label_name_hash(tags.iter().map(|(name, _)| *name));
                assert_eq!(
                    hash.tsid_from_label_name_hash(name_hash, tags.iter().map(|(_, value)| *value)),
                    expected
                );

                let mut builder = hash.builder();
                builder.clear();
                for (name, _) in tags {
                    builder.write_str(name);
                }
                let name_hash = builder.finish();
                builder.start_with_label_name_hash(name_hash);
                for (_, value) in tags {
                    builder.write_str(value);
                }
                assert_eq!(builder.finish(), expected);
                assert_eq!(builder.hash(), hash);
            }
        }
    }
}
