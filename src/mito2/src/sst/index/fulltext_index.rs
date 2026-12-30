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

use datatypes::schema::{FulltextAnalyzer, FulltextOptions};
use index::fulltext_index::{Analyzer, Config};

pub(crate) mod applier;
pub(crate) mod creator;
mod native;

pub(crate) const INDEX_BLOB_TYPE_TANTIVY: &str = "greptime-fulltext-index-v1";
/// Term postings written for `backend = 'tantivy'` columns in place of Tantivy
/// blobs; see `index::fulltext_index::native` for the layout.
pub(crate) const INDEX_BLOB_TYPE_NATIVE: &str = "greptime-fulltext-index-native-v1";
/// Recorded in the manifest's bloom version field for native postings, so that
/// `ADMIN BUILD_INDEX` rebuilds SSTs whose `tantivy` columns still hold Tantivy
/// blobs, which record 0. It shares that field with Bloom versions, so native
/// format changes go into their own fields instead of bumping it.
pub(crate) const FULLTEXT_NATIVE_VERSION: u8 = 1;
/// Bloom blobs tokenized by `ScriptTokenizer`. A new key instead of a config field so that
/// older versions, which would probe these tokens with their own rules and drop rows,
/// don't find the blob and scan without pruning.
pub(crate) const INDEX_BLOB_TYPE_BLOOM: &str = "greptime-fulltext-index-bloom-v2";
/// Version of the bloom blobs stored under [`INDEX_BLOB_TYPE_BLOOM`], recorded in the
/// manifest so that `ADMIN BUILD_INDEX` can find SSTs with older blobs. Version 3
/// splits kana and Hangul runs into bigrams. Queries tell version 2 blobs apart by
/// their `Config::cjk_bigrams` and only probe the tokens both versions store.
pub(crate) const FULLTEXT_BLOOM_VERSION: u8 = 3;
/// Version of a blob stored under [`INDEX_BLOB_TYPE_BLOOM`]. Versions 2 and 3
/// share the key; only version 3 records `cjk_bigrams` in its config.
pub(crate) fn bloom_blob_version(config: &Config) -> u8 {
    if config.cjk_bigrams {
        FULLTEXT_BLOOM_VERSION
    } else {
        2
    }
}

// `is_index_consistent_with_region` accepts a newer Bloom version but needs the
// exact native one, so every Bloom version must stay above it.
const _: () = assert!(FULLTEXT_BLOOM_VERSION > FULLTEXT_NATIVE_VERSION);
/// Bloom blobs from older versions. Their tokens don't follow `matches_term` boundaries,
/// so queries never probe them; they are kept only for index metadata listing.
pub(crate) const INDEX_BLOB_TYPE_BLOOM_V1: &str = "greptime-fulltext-index-bloom";

fn fulltext_config(options: &FulltextOptions) -> Config {
    Config {
        analyzer: match options.analyzer {
            FulltextAnalyzer::English => Analyzer::English,
            FulltextAnalyzer::Chinese => Analyzer::Chinese,
        },
        case_sensitive: options.case_sensitive,
        cjk_bigrams: true,
    }
}
