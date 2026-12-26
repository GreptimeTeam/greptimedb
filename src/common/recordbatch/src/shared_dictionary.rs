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

//! Memory accounting of dictionaries shared by the batches of a stream.

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use datatypes::arrow::array::{Array, ArrayRef, AsArray};

use crate::RecordBatch;
use crate::recordbatch::logical_column_memory_size;

/// Forget the dictionaries that are gone when there are more than these.
const MIN_PURGE_LEN: usize = 1024;

/// Measures the batches of a stream, counting each shared dictionary only once.
///
/// Mito splits a batch wherever its timestamps stop increasing, and the slices share the values
/// of their dictionary columns. When all the rows have the same timestamp every row is a slice,
/// and [`RecordBatch::logical_slice_memory_size`], which counts the whole dictionary in each one,
/// grows with the square of the rows.
///
/// Dictionaries are identified by the address of their values. The weak references keep that
/// address from being reused, but not the values alive.
#[derive(Default)]
pub(crate) struct SharedDictionaries {
    seen: HashMap<usize, Weak<dyn Array>>,
    purge_len: usize,
}

impl SharedDictionaries {
    /// Returns [`RecordBatch::logical_slice_memory_size`] without the top level dictionaries that
    /// an earlier call already counted.
    pub(crate) fn logical_slice_memory_size(&mut self, batch: &RecordBatch) -> usize {
        batch
            .df_record_batch()
            .columns()
            .iter()
            .fold(0, |total, column| {
                let size = match column.as_any_dictionary_opt() {
                    Some(dictionary) if !self.insert(dictionary.values()) => {
                        logical_column_memory_size(dictionary.keys())
                    }
                    _ => logical_column_memory_size(column),
                };
                total.saturating_add(size)
            })
    }

    /// Returns whether it is the first time these values are seen.
    fn insert(&mut self, values: &ArrayRef) -> bool {
        let address = Arc::as_ptr(values).cast::<()>().addr();
        if self.seen.contains_key(&address) {
            return false;
        }

        if self.seen.len() >= self.purge_len.max(MIN_PURGE_LEN) {
            self.seen.retain(|_, values| values.strong_count() > 0);
            self.purge_len = self.seen.len() * 2;
        }
        self.seen.insert(address, Arc::downgrade(values));
        true
    }
}

#[cfg(test)]
mod tests {
    use datatypes::arrow::array::{DictionaryArray, StringArray, UInt32Array};
    use datatypes::arrow::datatypes::UInt32Type;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};

    use super::*;
    use crate::DfRecordBatch;

    /// A batch whose rows are all different values of a dictionary.
    fn dictionary_batch(rows: usize) -> RecordBatch {
        let values = StringArray::from_iter_values((0..rows).map(|i| format!("coin-{i:08}")));
        let keys = UInt32Array::from_iter_values(0..rows as u32);
        let array = DictionaryArray::<UInt32Type>::new(keys, Arc::new(values));
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "tag",
            ConcreteDataType::dictionary_datatype(
                ConcreteDataType::uint32_datatype(),
                ConcreteDataType::string_datatype(),
            ),
            false,
        )]));
        let batch =
            DfRecordBatch::try_new(schema.arrow_schema().clone(), vec![Arc::new(array)]).unwrap();
        RecordBatch::from_df_record_batch(schema, batch)
    }

    #[test]
    fn test_slices_count_their_shared_dictionary_once() {
        let rows = 1000;
        let batch = dictionary_batch(rows);
        let whole = batch.logical_slice_memory_size();

        let slices = (0..rows)
            .map(|i| batch.slice(i, 1).unwrap())
            .collect::<Vec<_>>();
        let every_time: usize = slices
            .iter()
            .map(RecordBatch::logical_slice_memory_size)
            .sum();
        assert!(every_time > 500 * whole, "{every_time} vs {whole}");

        let mut dictionaries = SharedDictionaries::default();
        let once: usize = slices
            .iter()
            .map(|slice| dictionaries.logical_slice_memory_size(slice))
            .sum();
        assert_eq!(whole, once);
    }

    #[test]
    fn test_different_dictionaries_count_each_one() {
        let (a, b) = (dictionary_batch(10), dictionary_batch(10));
        let mut dictionaries = SharedDictionaries::default();
        // Interleaved, as when two files are read in the same stream.
        let total: usize = [&a, &b, &a, &b]
            .into_iter()
            .map(|batch| dictionaries.logical_slice_memory_size(batch))
            .sum();
        let keys = 2 * 10 * size_of::<u32>();
        assert_eq!(
            a.logical_slice_memory_size() + b.logical_slice_memory_size() + keys,
            total
        );
    }

    #[test]
    fn test_dropped_dictionaries_count_again_and_are_forgotten() {
        let mut dictionaries = SharedDictionaries::default();
        for _ in 0..MIN_PURGE_LEN * 4 {
            // Freed in every iteration: its address must not pass for one already seen.
            let batch = dictionary_batch(2);
            assert_eq!(
                batch.logical_slice_memory_size(),
                dictionaries.logical_slice_memory_size(&batch)
            );
        }
        assert!(dictionaries.seen.len() <= MIN_PURGE_LEN);
    }
}
