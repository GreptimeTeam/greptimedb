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
use crate::series_index::columnar::codec::{Dictionary, DictionaryBuilder};
use crate::series_index::columnar::reader::{ColumnarReader, MergeBlock, NarthexKeyRow};
use crate::series_index::columnar::writer::{ColumnarWriter, SeriesBlock, SeriesStats};
use crate::series_index::columnar::{TimeBounds, invalid};
use crate::series_index::{DEFAULT_MERGE_FAN_IN, MetricSeriesId};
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
    /// All inputs are series indexes. Only the first occurrence of each series ID
    /// writes labels; duplicates contribute their counts and time bounds only.
    pub(crate) async fn merge_series(&mut self, mut inputs: Vec<MergeCursor>) -> Result<()> {
        // Reuse the buffer across rows when a wider merge exceeds its inline capacity.
        let mut group = SmallVec::with_capacity(inputs.len());
        while !inputs.is_empty() {
            minimum_group(&inputs, &mut group, |input| input.head.id);
            let first = group[0];
            let head = inputs[first].head;
            // Only the input that writes the row needs its key size.
            let (key_len, labels) = inputs[first].key_size();
            if let Some((block, chunks)) =
                self.block
                    .prepare_row(&self.tags, &self.options, head.id.table_id, key_len)?
            {
                // Every output dictionary restarted, even for inputs that have not advanced.
                for input in &mut inputs {
                    input.reset_codes();
                }
                self.write_block(block, chunks).await?;
            }
            let row = self.block.tsids.len();
            inputs[first].append_labels(self, labels)?;
            self.block
                .push(head.id.tsid, inputs[first].stats(self.time_bounds)?);

            // Removing exhausted inputs in reverse leaves the remaining indices valid.
            for &index in group.iter().rev() {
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

/// Merge ordered, partition-filtered row streams into distinct canonical sparse keys.
/// Apply any time or routing predicates to each stream before calling this function.
/// Equal IDs must have identical labels, including across block boundaries.
/// The caller controls prefetch and keeps the source files alive until completion.
pub fn merge_narthex_keys<E>(
    inputs: Vec<BoxStream<'static, Result<NarthexKeyRow, E>>>,
) -> BoxStream<'static, Result<Vec<u8>, E>>
where
    E: From<crate::error::Error> + Send + 'static,
{
    Box::pin(merge_narthex_keys_with_bounds(inputs).map_ok(|(key, _)| key))
}

/// Like [`merge_narthex_keys`], returning the inclusive extrema of all input rows
/// with the same ID. Filter individual rows first when selecting a time window.
/// Older indexes use the caller-supplied file bounds for each row.
pub fn merge_narthex_keys_with_bounds<E>(
    inputs: Vec<BoxStream<'static, Result<NarthexKeyRow, E>>>,
) -> BoxStream<'static, Result<(Vec<u8>, FileTimeRange), E>>
where
    E: From<crate::error::Error> + Send + 'static,
{
    Box::pin(async_stream::try_stream! {
        let mut cursors = Vec::with_capacity(inputs.len());
        for mut input in inputs {
            if let Some(row) = input.try_next().await? {
                cursors.push((row, input));
            }
        }
        let mut group = SmallVec::with_capacity(cursors.len());
        while !cursors.is_empty() {
            minimum_group(&cursors, &mut group, |(row, _)| row.id());
            let first = group[0];
            let id = cursors[first].0.id();
            let (mut min, mut max) = cursors[first].0.time_range();
            let key = cursors[first].0.sparse_key().map_err(E::from)?;
            // Advance the representative last so its labels remain available
            // while checking all equal IDs, even across consecutive blocks.
            for &index in group.iter().rev() {
                if index != first && !cursors[first].0.labels().eq(cursors[index].0.labels()) {
                    Err(E::from(invalid("conflicting labels for the same series ID")))?;
                }
                loop {
                    let (lo, hi) = cursors[index].0.time_range();
                    min = min.min(lo);
                    max = max.max(hi);
                    let Some(next) = cursors[index].1.try_next().await? else {
                        drop(cursors.swap_remove(index));
                        break;
                    };
                    match next.id().cmp(&id) {
                        Ordering::Less => Err(E::from(invalid("unordered series index")))?,
                        Ordering::Equal => {
                            if !cursors[first].0.labels().eq(next.labels()) {
                                Err(E::from(invalid("conflicting labels for the same series ID")))?;
                            }
                            cursors[index].0 = next;
                        }
                        Ordering::Greater => {
                            cursors[index].0 = next;
                            break;
                        }
                    }
                }
            }
            yield (key, (min, max));
        }
    })
}

/// Finds all equal minimum heads in one pass without putting dictionary references in a heap.
fn minimum_group<T>(
    inputs: &[T],
    group: &mut SmallVec<[usize; DEFAULT_MERGE_FAN_IN]>,
    id: impl Fn(&T) -> MetricSeriesId,
) {
    group.clear();
    group.push(0);
    for (index, input) in inputs.iter().enumerate().skip(1) {
        let best = &inputs[group[0]];
        match id(input).cmp(&id(best)) {
            Ordering::Less => group.clear(),
            Ordering::Equal => (),
            Ordering::Greater => continue,
        }
        group.push(index);
    }
}

#[derive(Clone, Copy)]
struct Head {
    row: usize,
    id: MetricSeriesId,
}

impl Head {
    fn new(block: &MergeBlock, row: usize) -> Self {
        let id = MetricSeriesId {
            table_id: block.table_id,
            tsid: block.tsids[row],
        };
        Self { row, id }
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

    fn key_size(&self) -> (usize, usize) {
        sparse_key_size(self.block.label_lens(self.head.row))
    }

    fn stats(&self, bounds: TimeBounds) -> Result<SeriesStats> {
        let row = self.head.row;
        SeriesStats::new(bounds, self.block.counts[row], self.block.time_range(row))
    }

    /// Consumes an ID run even when it straddles blocks.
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
                let order = self.head.id.cmp(&next.id);
                self.head = next;
                order
            } else {
                // Keep the last ID for the ordering check and release the decoded block.
                let tail = self.head.id;
                self.block = MergeBlock::default();
                self.columns.clear();
                let Some(block) = self.blocks.try_next().await? else {
                    return Ok(false);
                };
                let next = Head::new(&block, 0);
                let order = tail.cmp(&next.id);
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
            let ordinal = writer
                .ordinals
                .get(tag.column_id)
                .ok_or_else(|| invalid("unknown series tag in merge"))?;
            self.columns.push(ColumnMap::new(ordinal, dict));
        }
        Ok(())
    }

    fn append_labels(&mut self, writer: &mut ColumnarWriter, labels: usize) -> Result<()> {
        if self.columns.is_empty() {
            self.map_columns(writer)?;
        }
        let row = writer.block.tsids.len();
        let mut remaining = labels;
        for (column, (_, dict)) in self.columns.iter_mut().zip(&self.block.tags) {
            if remaining == 0 {
                break;
            }
            let code = dict.codes[self.head.row];
            if let Some(label) = dict.value(code) {
                let builder = writer.block.column(column.ordinal);
                column.append(builder, row, code as usize, label);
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
        let codes = if dict.len() <= dict.codes.len() {
            vec![0; dict.len()]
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
