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

//! Merges decoded series blocks without constructing a sparse key per input row.

use std::cmp::Ordering;

use futures::TryStreamExt;
use futures::stream::BoxStream;
use mito_codec::row_converter::sparse::sparse_key_size;
use smallvec::SmallVec;

use crate::error::Result;
use crate::series_index::MetricSeriesId;
use crate::series_index::columnar::codec::{Dictionary, DictionaryBuilder};
use crate::series_index::columnar::reader::{ColumnarReader, MergeBlock};
use crate::series_index::columnar::writer::{ColumnarWriter, SeriesBlock, SeriesStats};
use crate::series_index::columnar::{TimeBounds, invalid};
use crate::sst::file::FileTimeRange;

/// A nonempty input. Both the head and its code translations belong to this block.
/// A block is released before the next one is read, so only the key of the row the
/// next block is ordered against survives the boundary.
pub(crate) struct MergeCursor {
    blocks: BoxStream<'static, Result<MergeBlock>>,
    block: MergeBlock,
    head: Head,
    columns: Vec<ColumnMap>,
}

impl ColumnarWriter {
    /// All inputs are series indexes. Only the first occurrence of each exact key
    /// writes labels; duplicates contribute their counts and time bounds only.
    pub(crate) async fn merge_series(&mut self, mut inputs: Vec<MergeCursor>) -> Result<()> {
        while !inputs.is_empty() {
            let group = minimum_group(&inputs);
            let first = group[0];
            let head = inputs[first].head;
            if let Some((block, chunks)) =
                self.block
                    .prepare_row(&self.tags, &self.options, head.id.table_id, head.key_len)?
            {
                // Every output dictionary restarted, even for inputs that have not advanced.
                for input in &mut inputs {
                    input.reset_codes();
                }
                self.write_block(block, chunks).await?;
            }
            let row = self.block.tsids.len();
            inputs[first].append_labels(self)?;
            self.block
                .push(head.id.tsid, inputs[first].stats(self.time_bounds)?);

            // Removing exhausted inputs in reverse leaves the remaining indices valid.
            for index in group.into_iter().rev() {
                let input = &mut inputs[index];
                if index != first {
                    self.block.aggregate(row, input.stats(self.time_bounds)?)?;
                }
                if !input
                    .advance(&mut self.block, row, self.time_bounds)
                    .await?
                {
                    inputs.swap_remove(index);
                }
            }
        }
        Ok(())
    }
}

/// Maintenance merges four files. A single pass finds all equal heads, without
/// putting dictionary references into a heap or comparing equal keys twice.
fn minimum_group(inputs: &[MergeCursor]) -> SmallVec<[usize; 4]> {
    let mut group = SmallVec::<[usize; 4]>::new();
    group.push(0);
    for (index, input) in inputs.iter().enumerate().skip(1) {
        let best = &inputs[group[0]];
        match input.head.compare(&input.block, best.head, &best.block) {
            Ordering::Less => group.clear(),
            Ordering::Equal => (),
            Ordering::Greater => continue,
        }
        group.push(index);
    }
    group
}

#[derive(Clone, Copy)]
struct Head {
    row: usize,
    id: MetricSeriesId,
    key_len: usize,
    labels: usize,
}

impl Head {
    fn new(block: &MergeBlock, row: usize) -> Self {
        let (key_len, labels) = sparse_key_size(block.labels(row).map(|(_, label)| label));
        let id = MetricSeriesId {
            table_id: block.table_id,
            tsid: block.tsids[row],
        };
        Self {
            row,
            id,
            key_len,
            labels,
        }
    }

    /// The labels the exact key keeps, which `sparse_key_size` bounds.
    fn labels<'a>(self, block: &'a MergeBlock) -> impl Iterator<Item = (u32, &'a str)> + 'a {
        block.labels(self.row).take(self.labels)
    }

    fn compare(self, block: &MergeBlock, other: Self, right: &MergeBlock) -> Ordering {
        // The prefix and column IDs are big-endian, so numeric order is byte order.
        // Memcomparable strings have the same order as their UTF-8 bytes. Codes and
        // ordinals are local to one file.
        self.id
            .cmp(&other.id)
            .then_with(|| self.labels(block).cmp(other.labels(right)))
    }
}

/// The last row of a block, copied out so the block can be released before its
/// successor is decoded. It holds only the labels the exact key keeps.
struct Tail {
    id: MetricSeriesId,
    labels: Vec<(u32, Box<str>)>,
}

impl Tail {
    fn new(block: &MergeBlock, head: Head) -> Self {
        Self {
            id: head.id,
            labels: head
                .labels(block)
                .map(|(id, label)| (id, Box::from(label)))
                .collect(),
        }
    }

    /// Orders the last row of one block against the first row of the next.
    fn compare(&self, block: &MergeBlock, head: Head) -> Ordering {
        self.id.cmp(&head.id).then_with(|| {
            self.labels
                .iter()
                .map(|(id, label)| (*id, label.as_ref()))
                .cmp(head.labels(block))
        })
    }
}

impl MergeCursor {
    /// Pulls the first block while the other sources open concurrently.
    pub(crate) async fn open(reader: ColumnarReader, range: FileTimeRange) -> Result<Option<Self>> {
        let mut blocks = reader.read_merge_blocks(range);
        let Some(block) = blocks.try_next().await? else {
            return Ok(None);
        };
        let head = Head::new(&block, 0);
        Ok(Some(Self {
            blocks,
            block,
            head,
            columns: Vec::new(),
        }))
    }

    fn stats(&self, bounds: TimeBounds) -> Result<SeriesStats> {
        let row = self.head.row;
        SeriesStats::new(bounds, self.block.counts[row], self.block.time_range(row))
    }

    /// Consumes a run even if it straddles blocks. Descriptors check coarse order
    /// only, so a descending label suffix must still fail the merge.
    async fn advance(
        &mut self,
        output: &mut SeriesBlock,
        row: usize,
        bounds: TimeBounds,
    ) -> Result<bool> {
        loop {
            let next_row = self.head.row + 1;
            let order = if next_row < self.block.tsids.len() {
                let next = Head::new(&self.block, next_row);
                let order = self.head.compare(&self.block, next, &self.block);
                self.head = next;
                order
            } else {
                // An input holds one decoded block at a time: copy out the row the next
                // block is ordered against, then release this block before reading it.
                let tail = Tail::new(&self.block, self.head);
                self.block = MergeBlock::default();
                self.columns.clear();
                let Some(block) = self.blocks.try_next().await? else {
                    return Ok(false);
                };
                let next = Head::new(&block, 0);
                let order = tail.compare(&block, next);
                self.block = block;
                self.head = next;
                order
            };
            match order {
                Ordering::Less => return Ok(true),
                Ordering::Equal => output.aggregate(row, self.stats(bounds)?)?,
                Ordering::Greater => {
                    return Err(invalid("series input is not sorted by primary key"));
                }
            }
        }
    }

    fn reset_codes(&mut self) {
        for column in &mut self.columns {
            column.codes.fill(0);
        }
    }

    fn map_columns(&mut self, writer: &ColumnarWriter) -> Result<()> {
        for (tag, dict) in &self.block.tags {
            let ordinal = *writer
                .ordinals
                .get(&tag.column_id)
                .ok_or_else(|| invalid("unknown series tag in merge"))?;
            self.columns.push(ColumnMap::new(ordinal, dict));
        }
        Ok(())
    }

    fn append_labels(&mut self, writer: &mut ColumnarWriter) -> Result<()> {
        if self.columns.is_empty() {
            self.map_columns(writer)?;
        }
        let row = writer.block.tsids.len();
        let mut remaining = self.head.labels;
        for (column, (_, dict)) in self.columns.iter_mut().zip(&self.block.tags) {
            if remaining == 0 {
                break;
            }
            let code = dict.codes[self.head.row] as usize;
            if let Some(label) = dict.values[code].as_deref() {
                let builder =
                    writer.block.columns[column.ordinal].get_or_insert_with(Default::default);
                column.append(builder, row, code, label);
                remaining -= 1;
            }
        }
        Ok(())
    }
}

/// Codes are assigned lazily, in output first-occurrence order. Zero is reserved
/// for null, so it also marks a non-null entry that has not been translated yet.
struct ColumnMap {
    ordinal: usize,
    codes: Vec<u32>,
}

impl ColumnMap {
    fn new(ordinal: usize, dict: &Dictionary) -> Self {
        // A distinct value per row cannot reuse a translation. The dictionary
        // includes the null slot, so even a fully populated unique column skips it.
        let codes = if dict.values.len() <= dict.codes.len() {
            vec![0; dict.values.len()]
        } else {
            Vec::new()
        };
        Self { ordinal, codes }
    }

    fn append(&mut self, builder: &mut DictionaryBuilder, row: usize, code: usize, label: &str) {
        match self.codes.get_mut(code) {
            Some(slot) if *slot != 0 => builder.append_code(row, *slot),
            Some(slot) => *slot = builder.append(row, label),
            None => {
                builder.append(row, label);
            }
        }
    }
}
