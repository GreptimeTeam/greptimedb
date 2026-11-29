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

//! Immutable samples objects resident in the bulk memtable.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use datatypes::arrow::array::{
    ArrayRef, BinaryArray, Float64Array, Int64Array, UInt8Array, UInt64Array, new_null_array,
};
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::{DataType, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, consts};

use super::metadata::Block;
use super::writer::SamplesWriter;
use super::{ValueColumn, codec, histogram, invalid};
use crate::error::{ComputeArrowSnafu, NewRecordBatchSnafu, Result};

#[derive(Debug, Clone)]
pub(crate) struct NarthexBulkPart(Arc<MemoryArtifact>, usize);

#[derive(Debug)]
pub(super) struct MemoryArtifact {
    pub(super) file_id: FileId,
    pub(super) manifest: Bytes,
    pub(super) parts: Vec<Bytes>,
    pub(super) blocks: Vec<(usize, Block)>,
    pub(super) fields: Vec<ValueColumn>,
    pub(super) attempted: AtomicBool,
    pub(super) duplicates: bool,
}

pub(crate) struct BulkWriter(SamplesWriter);

impl BulkWriter {
    pub(crate) fn new(metadata: RegionMetadataRef) -> Result<Self> {
        Ok(Self(SamplesWriter::memory(metadata, Default::default())?))
    }

    pub(crate) fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        self.0.push_memory(batch)
    }

    pub(crate) fn finish(self) -> Result<NarthexBulkPart> {
        self.0.finish_memory()
    }
}

impl NarthexBulkPart {
    pub(super) fn new(artifact: MemoryArtifact) -> Self {
        let retained_bytes = size_of::<MemoryArtifact>()
            + artifact.manifest.len()
            + artifact.parts.capacity() * size_of::<Bytes>()
            + artifact.parts.iter().map(Bytes::len).sum::<usize>()
            + artifact.blocks.capacity() * size_of::<(usize, Block)>()
            + artifact
                .blocks
                .iter()
                .map(|(_, b)| b.columns.capacity() * size_of::<super::metadata::Column>())
                .sum::<usize>()
            + artifact.fields.capacity() * size_of::<ValueColumn>()
            + artifact
                .fields
                .iter()
                .map(|f| f.name.capacity() + f.data_type.capacity())
                .sum::<usize>();
        Self(Arc::new(artifact), retained_bytes)
    }

    pub(crate) async fn upload(
        &self,
        store: object_store::ObjectStore,
        prefix: &str,
    ) -> Result<()> {
        use crate::series_index::artifact_writer::Outputs;
        let mut outputs = Outputs {
            store,
            active: None,
            paths: Vec::new(),
            committed: false,
        };
        let parts = self
            .parts()
            .iter()
            .enumerate()
            .map(|(i, bytes)| (super::part_path(prefix, i as u32), bytes));
        for (path, bytes) in parts.chain(std::iter::once((
            crate::sst::location::narthex_manifest_path(prefix),
            self.manifest(),
        ))) {
            outputs.open(path).await?;
            outputs.write(bytes.clone()).await?;
            outputs.close().await?;
        }
        outputs.committed = true;
        Ok(())
    }

    pub(crate) fn series_count(&self) -> u64 {
        self.0
            .blocks
            .iter()
            .filter(|(_, block)| block.ordinal == 0)
            .count() as u64
    }

    pub(crate) fn file_id(&self) -> FileId {
        self.0.file_id
    }
    pub(crate) fn manifest(&self) -> &Bytes {
        &self.0.manifest
    }
    pub(crate) fn parts(&self) -> &[Bytes] {
        &self.0.parts
    }
    pub(crate) fn duplicates(&self) -> bool {
        self.0.duplicates
    }

    /// A retry takes the rewrite path with a fresh identity, since cleanup of the
    /// old attempt may still be in progress or its manifest edit may be visible.
    pub(crate) fn claim_upload(&self) -> bool {
        !self.0.attempted.swap(true, Ordering::Relaxed)
    }

    pub(crate) fn size_bytes(&self) -> usize {
        self.1
    }

    fn key(&self, part: usize, block: &Block) -> Bytes {
        let start = block.key.offset as usize;
        self.0.parts[part].slice(start..start + block.key.length as usize)
    }

    pub(crate) fn primary_keys(&self) -> crate::memtable::BoxedPrimaryKeyIterator {
        let part = self.clone();
        Box::new((0..part.0.blocks.len()).map(move |index| {
            let (i, block) = &part.0.blocks[index];
            part.key(*i, block)
        }))
    }

    pub(crate) fn read(
        &self,
        schema: SchemaRef,
    ) -> impl Iterator<Item = Result<RecordBatch>> + Send + use<> {
        let part = self.clone();
        (0..part.0.blocks.len()).map(move |index| {
            let (i, block) = &part.0.blocks[index];
            let key = part.key(*i, block);
            let rows = block.rows as usize;
            let columns = schema
                .fields()
                .iter()
                .map(|field| -> Result<ArrayRef> {
                    let ty = field.data_type();
                    let name = field.name().as_str();
                    if name == consts::PRIMARY_KEY_COLUMN_NAME {
                        let keys = BinaryArray::from_iter_values(std::iter::repeat_n(&key, rows));
                        return cast(&keys, ty).context(ComputeArrowSnafu);
                    }
                    let (role, id) = match name {
                        consts::SEQUENCE_COLUMN_NAME => (2, 0),
                        consts::OP_TYPE_COLUMN_NAME => (3, 0),
                        _ if matches!(ty, DataType::Timestamp(_, _)) => (1, 0),
                        _ => (
                            4,
                            part.0
                                .fields
                                .iter()
                                .find(|f| f.name == name)
                                .ok_or_else(|| invalid("unknown bulk samples field"))?
                                .column_id,
                        ),
                    };
                    let Some(col) = block
                        .columns
                        .iter()
                        .find(|c| c.role == role && (role != 4 || c.id == id))
                    else {
                        return Ok(new_null_array(ty, rows));
                    };
                    let payload = col.payload;
                    let bytes = payload.unpack(
                        &part.0.parts[*i][payload.offset as usize..payload.end()? as usize],
                    )?;
                    match role {
                        1 => {
                            let times = codec::decode_numbers(&bytes, payload.encoding, rows)?
                                .into_iter()
                                .map(|v| v as i64)
                                .collect::<Vec<_>>();
                            cast(&Int64Array::from(times), ty).context(ComputeArrowSnafu)
                        }
                        2 => Ok(Arc::new(UInt64Array::from(codec::decode_numbers(
                            &bytes,
                            payload.encoding,
                            rows,
                        )?))),
                        3 => Ok(Arc::new(UInt8Array::from(codec::decode_operations(
                            &bytes,
                            payload.encoding,
                            rows,
                        )?))),
                        _ if *ty == DataType::Float64 => Ok(Arc::new(Float64Array::from_iter(
                            codec::decode_float(&bytes, rows, col.nulls)?
                                .into_iter()
                                .map(|v| v.map(f64::from_bits)),
                        ))),
                        _ => Ok(Arc::new(histogram::decode(&bytes, ty, rows, col.nulls)?)),
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(schema.clone(), columns).context(NewRecordBatchSnafu)
        })
    }
}
