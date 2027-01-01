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

//! Parallel JSON conversion of large file collections. Serde still owns the
//! enclosing object, field names, separators, and all non-file fields.

use rayon::prelude::*;
use serde::Serialize;

// Limit temporary storage to one batch per caller, not one per Rayon worker.
pub(crate) const FILE_BATCH_SIZE: usize = 8192;
pub(crate) const MIN_PARALLEL_FILES: usize = 2048;
const MIN_PARALLEL_DECODE_BYTES: usize = 1024 * 1024;

tokio::task_local! {
    // Only a JSON slice/string can lend RawValues. Keep ordinary Serde calls
    // (in particular from_value and reader-based decoding) on their native path.
    static PARALLEL_MANIFEST_CODEC: ();
}

pub(crate) fn encode<T: Serialize>(value: &T) -> serde_json::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    encode_to(&mut bytes, value)?;
    Ok(bytes)
}

pub(crate) fn encode_to(
    writer: impl std::io::Write,
    value: &impl Serialize,
) -> serde_json::Result<()> {
    PARALLEL_MANIFEST_CODEC.sync_scope((), || serde_json::to_writer(writer, value))
}

pub(crate) fn decode<T>(
    size: usize,
    parse: impl Fn() -> serde_json::Result<T>,
) -> serde_json::Result<T> {
    if size < MIN_PARALLEL_DECODE_BYTES {
        return parse();
    }
    // Retry a malformed record with the original decoder for its absolute line
    // and column rather than a location relative to the individual file.
    PARALLEL_MANIFEST_CODEC
        .sync_scope((), &parse)
        .or_else(|_| parse())
}

fn is_parallel_codec_enabled() -> bool {
    PARALLEL_MANIFEST_CODEC.try_with(|_| ()).is_ok()
}

#[cfg(test)]
pub(crate) fn assert_decode_attempts<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    expected: usize,
) {
    use std::cell::Cell;

    assert!(bytes.len() >= MIN_PARALLEL_DECODE_BYTES);
    let data = std::str::from_utf8(bytes).unwrap();
    let attempts = Cell::new(0);
    let result = decode(data.len(), || {
        assert_eq!(is_parallel_codec_enabled(), attempts.get() == 0);
        attempts.set(attempts.get() + 1);
        serde_json::from_str::<T>(data)
    });
    assert_eq!(attempts.get(), expected);
    assert_eq!(result.is_ok(), expected == 1);
}

// Conversion happens on the shared Rayon pool, but only the caller accesses
// the serializer or writer. In particular, a blocked upload cannot park a pool worker.
fn convert_batch<T: Sync, U: Send, E>(
    input: &[T],
    f: impl Fn(&T) -> serde_json::Result<U> + Sync + Send,
    consume: impl FnMut(U) -> Result<(), E>,
    error: impl Fn(serde_json::Error) -> E,
) -> Result<(), E> {
    if input.len() < MIN_PARALLEL_FILES {
        let mut consume = consume;
        for item in input {
            consume(f(item).map_err(&error)?)?;
        }
        return Ok(());
    }
    let results = input
        .par_iter()
        .with_min_len(512)
        .map(f)
        .collect::<serde_json::Result<Vec<_>>>()
        .map_err(error)?;
    results.into_iter().try_for_each(consume)
}

// Serde finds record boundaries, including escaped strings and nested fields.
// Borrow the input until all workers finish, then reuse the batch allocation.
fn decode_batches<T: Sync, U: Send, E: serde::de::Error>(
    mut next: impl FnMut() -> Result<Option<T>, E>,
    decode: impl Fn(&T) -> serde_json::Result<U> + Sync + Send,
    mut insert: impl FnMut(U),
) -> Result<(), E> {
    let mut batch = Vec::new();
    loop {
        while batch.len() < FILE_BATCH_SIZE {
            let Some(item) = next()? else { break };
            batch.push(item);
        }
        convert_batch(
            &batch,
            &decode,
            |item| {
                insert(item);
                Ok(())
            },
            E::custom,
        )?;
        if batch.len() < FILE_BATCH_SIZE {
            return Ok(());
        }
        batch.clear();
    }
}

pub(crate) mod file_map {
    use std::fmt;

    use serde::de::{MapAccess, Visitor};
    use serde::ser::SerializeMap;
    use serde::{Deserializer, Serializer};
    use serde_json::value::{RawValue, to_raw_value};
    use store_api::storage::FileId;

    use crate::manifest::codec::{
        FILE_BATCH_SIZE, MIN_PARALLEL_FILES, convert_batch, decode_batches,
        is_parallel_codec_enabled,
    };
    use crate::sst::file::FileMetaRef;
    use crate::sst::file_map::FileMap;

    type Files = FileMap<FileMetaRef>;

    pub(crate) fn serialize<S: Serializer>(
        files: &Files,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if files.len() < MIN_PARALLEL_FILES || !is_parallel_codec_enabled() {
            return serializer.collect_map(files.iter());
        }
        let mut map = serializer.serialize_map(Some(files.len()))?;
        let mut iter = files.iter().peekable();
        let mut batch = Vec::with_capacity(FILE_BATCH_SIZE.min(files.len()));
        while iter.peek().is_some() {
            batch.extend(iter.by_ref().take(FILE_BATCH_SIZE));
            convert_batch(
                &batch,
                |(id, file)| Ok((*id, to_raw_value(file)?)),
                |(id, raw)| map.serialize_entry(id, &raw),
                serde::ser::Error::custom,
            )?;
            batch.clear();
        }
        map.end()
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Files, D::Error> {
        d.deserialize_map(FileMapVisitor)
    }

    struct FileMapVisitor;
    impl<'de> Visitor<'de> for FileMapVisitor {
        type Value = Files;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a map of file IDs to file metadata")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Files, A::Error> {
            let mut files = Files::default();
            if !is_parallel_codec_enabled() {
                while let Some((id, file)) = map.next_entry()? {
                    files.insert(id, file);
                }
                return Ok(files);
            }
            // Insert in wire order: the last occurrence of a duplicate key wins.
            decode_batches(
                || map.next_entry::<FileId, &RawValue>(),
                |(id, raw)| Ok((*id, serde_json::from_str(raw.get())?)),
                |(id, file)| {
                    files.insert(id, file);
                },
            )?;
            Ok(files)
        }
    }
}

pub(crate) mod file_list {
    use std::fmt;
    use std::marker::PhantomData;

    use serde::de::{DeserializeOwned, SeqAccess, Visitor};
    use serde::ser::SerializeSeq;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use serde_json::value::{RawValue, to_raw_value};

    use crate::manifest::codec::{
        FILE_BATCH_SIZE, MIN_PARALLEL_FILES, convert_batch, decode_batches,
        is_parallel_codec_enabled,
    };

    pub(crate) fn serialize<S: Serializer, T: Serialize + Sync>(
        files: &[T],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if files.len() < MIN_PARALLEL_FILES || !is_parallel_codec_enabled() {
            return files.serialize(serializer);
        }
        let mut list = serializer.serialize_seq(Some(files.len()))?;
        for batch in files.chunks(FILE_BATCH_SIZE) {
            convert_batch(
                batch,
                to_raw_value,
                |raw| list.serialize_element(&raw),
                serde::ser::Error::custom,
            )?;
        }
        list.end()
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>, T: DeserializeOwned + Send>(
        d: D,
    ) -> Result<Vec<T>, D::Error> {
        if !is_parallel_codec_enabled() {
            return Vec::deserialize(d);
        }
        d.deserialize_seq(FileListVisitor(PhantomData))
    }

    struct FileListVisitor<T>(PhantomData<T>);
    impl<'de, T: DeserializeOwned + Send> Visitor<'de> for FileListVisitor<T> {
        type Value = Vec<T>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a list of file metadata")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<T>, A::Error> {
            let mut files = Vec::new();
            decode_batches(
                || seq.next_element::<&RawValue>(),
                |raw| serde_json::from_str(raw.get()),
                |file| files.push(file),
            )?;
            Ok(files)
        }
    }
}
