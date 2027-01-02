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

//! Builds native postings blobs off the caller's task.

use std::sync::Arc;

use common_base::tokenizer::TokenizerRef;
use common_error::ext::BoxedError;
use common_telemetry::warn;
use futures::io::Cursor;
use futures::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use index::external_provider::{ExternalTempFileProvider, Writer as SpillWriter};
use index::fulltext_index::error::{
    AbortedSnafu, Error as IndexError, ExternalSnafu, IoSnafu, JoinSnafu, Result as IndexResult,
};
use index::fulltext_index::native::NativeIndexWriter;
use snafu::{OptionExt, ResultExt};
use tokio::task::JoinHandle;

use crate::error::{FulltextFinishSnafu, Result, UnexpectedSnafu};
use crate::sst::index::intermediate::TempFileProvider;

/// Whether `err` means the target's data cannot be indexed, so the target
/// writes no blob for this file and queries scan its rows instead.
pub(crate) fn skips_target(err: &IndexError) -> bool {
    matches!(
        err,
        IndexError::RowOverBudget { .. } | IndexError::NativeIndexTooLarge { .. }
    )
}

const BATCH_BYTES: usize = 1 << 20;
const BATCH_ROWS: usize = 8192;
const SPILL_GROUP: &str = "native";
const SPILL_FILE: &str = "frames";

/// Feeds rows to a [`NativeIndexWriter`] in batches.
///
/// A batch is indexed as a blocking task that owns the writer, so tokenizing it
/// overlaps with encoding the SST rows that produce the next batch. At most one
/// batch is in flight. An idle builder holds no blocking thread, so builders
/// sharing a small blocking pool cannot wait on each other.
///
/// Frames the writer has encoded are moved to an intermediate file between
/// batches; memory holds the frames encoded since the last batch plus the
/// directories.
pub(crate) struct NativeIndexBuilder {
    batch: String,
    ends: Vec<usize>,
    writer: Option<NativeIndexWriter>,
    running: Option<JoinHandle<IndexResult<NativeIndexWriter>>>,
    /// Memory usage of the writer when it was handed to `running`, plus the
    /// batch it is indexing.
    running_bytes: usize,
    temp: Arc<TempFileProvider>,
    spill: Option<SpillWriter>,
}

impl NativeIndexBuilder {
    pub(crate) fn new(
        case_sensitive: bool,
        positions: bool,
        budget: usize,
        temp: Arc<TempFileProvider>,
    ) -> Self {
        Self {
            batch: String::new(),
            ends: Vec::new(),
            writer: Some(if positions {
                NativeIndexWriter::with_positions(case_sensitive, budget)
            } else {
                NativeIndexWriter::new(case_sensitive, budget)
            }),
            running: None,
            running_bytes: 0,
            temp,
            spill: None,
        }
    }

    /// A builder of the postings of a column with a registered tokenizer.
    pub(crate) fn with_tokenizer(
        tokenizer: TokenizerRef,
        budget: usize,
        temp: Arc<TempFileProvider>,
    ) -> Self {
        Self {
            writer: Some(NativeIndexWriter::with_tokenizer(tokenizer, budget)),
            ..Self::new(false, false, budget, temp)
        }
    }

    pub(crate) fn memory_usage(&self) -> usize {
        let writer = self
            .writer
            .as_ref()
            .map_or(self.running_bytes, NativeIndexWriter::memory_usage);
        writer + self.batch.capacity() + self.ends.capacity() * size_of::<usize>()
    }

    pub(crate) async fn push(&mut self, text: &str) -> IndexResult<()> {
        self.batch.push_str(text);
        self.ends.push(self.batch.len());
        if self.batch.len() >= BATCH_BYTES || self.ends.len() >= BATCH_ROWS {
            self.send().await?;
        }
        Ok(())
    }

    /// Returns the whole blob, or `None` if the data cannot be indexed (see
    /// [`skips_target`]). Spilled frames are read back from the intermediate
    /// file, which the caller removes with [`Self::cleanup`] once the blob is
    /// written.
    pub(crate) async fn finish(&mut self) -> Result<Option<Box<dyn AsyncRead + Unpin + Send>>> {
        let tail = match self.finish_writer().await {
            Ok(tail) => tail,
            Err(err) if skips_target(&err) => {
                warn!(err; "Skip writing the native fulltext index");
                return Ok(None);
            }
            Err(err) => return Err(err).context(FulltextFinishSnafu),
        };
        let Some(mut spill) = self.spill.take() else {
            return Ok(Some(Box::new(Cursor::new(tail))));
        };
        spill
            .close()
            .await
            .context(IoSnafu)
            .context(FulltextFinishSnafu)?;
        let mut files = self
            .temp
            .read_all(SPILL_GROUP)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)
            .context(FulltextFinishSnafu)?;
        // Each builder has its own intermediate directory.
        if files.len() != 1 {
            return UnexpectedSnafu {
                reason: format!("expected one native spill file, found {}", files.len()),
            }
            .fail();
        }
        let (_, spilled) = files.pop().unwrap();
        Ok(Some(Box::new(spilled.chain(Cursor::new(tail)))))
    }

    async fn finish_writer(&mut self) -> IndexResult<Vec<u8>> {
        self.send().await?;
        let mut writer = self.take_writer().await?;
        self.spill_frames(&mut writer).await?;
        tokio::task::spawn_blocking(move || writer.finish())
            .await
            .context(JoinSnafu)?
    }

    /// Waits for the batch in flight and removes the intermediate files.
    pub(crate) async fn cleanup(&mut self) -> Result<()> {
        if let Some(running) = self.running.take() {
            // The writer is dropped either way; only its spill output matters.
            let _ = running.await;
        }
        if let Some(mut spill) = self.spill.take() {
            let _ = spill.close().await;
        }
        self.temp.cleanup().await
    }

    async fn send(&mut self) -> IndexResult<()> {
        let texts = std::mem::take(&mut self.batch);
        let ends = std::mem::take(&mut self.ends);
        let mut writer = self.take_writer().await?;
        self.spill_frames(&mut writer).await?;
        self.running_bytes =
            writer.memory_usage() + texts.capacity() + ends.capacity() * size_of::<usize>();
        self.running = Some(tokio::task::spawn_blocking(move || {
            let mut start = 0;
            for end in ends {
                writer.push(&texts[start..end])?;
                start = end;
            }
            Ok(writer)
        }));
        Ok(())
    }

    async fn take_writer(&mut self) -> IndexResult<NativeIndexWriter> {
        if let Some(running) = self.running.take() {
            return running.await.context(JoinSnafu)?;
        }
        // A failed batch drops the writer; the build must not continue.
        self.writer.take().context(AbortedSnafu)
    }

    async fn spill_frames(&mut self, writer: &mut NativeIndexWriter) -> IndexResult<()> {
        let frames = writer.take_encoded();
        if frames.is_empty() {
            return Ok(());
        }
        let spill = match &mut self.spill {
            Some(spill) => spill,
            None => self.spill.insert(
                self.temp
                    .create(SPILL_GROUP, SPILL_FILE)
                    .await
                    .map_err(BoxedError::new)
                    .context(ExternalSnafu)?,
            ),
        };
        spill.write_all(&frames).await.context(IoSnafu)
    }
}
