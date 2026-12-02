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

//! Shared utilities for mito2 benchmarks.
//!
//! Provides a TSBS cpu-like data generator ([`CpuDataGenerator`]) and schema
//! ([`cpu_metadata`]) used by multiple benchmark binaries in this directory.

use api::v1::value::ValueData;
use api::v1::{Row, Rows, SemanticType};
use datafusion_common::Column;
use datafusion_expr::{Expr, lit};
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use rand::Rng;
use rand::rngs::ThreadRng;
use rand::seq::IndexedRandom;
use store_api::metadata::{
    ColumnMetadata, RegionMetadata, RegionMetadataBuilder, RegionMetadataRef,
};
use store_api::storage::{ColumnId, RegionId};
use table::predicate::Predicate;

use crate::memtable::KeyValues;
use crate::read::read_columns::ReadColumns;
pub use crate::sst::index::bloom_filter::creator::BloomFilterIndexer;
pub use crate::sst::index::inverted_index::creator::InvertedIndexer;
use crate::sst::parquet::file_range::{PreFilterMode, RangeBase};
use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::reader::SimpleFilterContext;
use crate::test_util::memtable_util::region_metadata_to_row_schema;

/// Builds the actual encoded-PK-to-flat conversion used by the SST reader.
pub fn pk_materializer_for_bench(
    metadata: RegionMetadataRef,
    columns: Vec<ColumnId>,
    file_schema: SchemaRef,
) -> impl Fn(RecordBatch) -> crate::error::Result<RecordBatch> {
    let format = FlatReadFormat::new(
        metadata,
        ReadColumns::new(columns),
        Some(file_schema),
        "bench",
        false,
    )
    .unwrap();
    move |batch| format.convert_batch(batch, None)
}

/// Builds a precise-filter benchmark with tags left encoded in the primary key.
pub fn tag_filter_for_bench(
    metadata: RegionMetadataRef,
    filters: &[Expr],
) -> impl Fn(RecordBatch) -> crate::error::Result<Option<RecordBatch>> {
    let read_format = FlatReadFormat::new(
        metadata.clone(),
        ReadColumns::new([metadata.time_index_column().column_id]),
        None,
        "bench",
        true,
    )
    .unwrap();
    let base = RangeBase {
        filters: filters
            .iter()
            .map(|expr| SimpleFilterContext::new_opt(&metadata, None, expr).unwrap())
            .collect(),
        dyn_filters: vec![],
        read_format,
        expected_metadata: None,
        prune_schema: metadata.schema.clone(),
        codec: mito_codec::row_converter::build_primary_key_codec(&metadata),
        compat_batch: None,
        pre_filter_mode: PreFilterMode::All,
        partition_filter: None,
    };
    move |batch| base.precise_filter_flat(batch, false, false)
}

pub struct Host {
    pub hostname: String,
    pub region: String,
    pub datacenter: String,
    pub rack: String,
    pub os: String,
    pub arch: String,
    pub team: String,
    pub service: String,
    pub service_version: String,
    pub service_environment: String,
}

impl Host {
    pub fn random_with_id(id: usize) -> Host {
        let mut rng = rand::rng();
        let region = format!("ap-southeast-{}", rng.random_range(0..10));
        let datacenter = format!(
            "{}{}",
            region,
            ['a', 'b', 'c', 'd', 'e'].choose(&mut rng).unwrap()
        );
        Host {
            hostname: format!("host_{id}"),
            region,
            datacenter,
            rack: rng.random_range(0..100).to_string(),
            os: "Ubuntu16.04LTS".to_string(),
            arch: "x86".to_string(),
            team: "CHI".to_string(),
            service: rng.random_range(0..100).to_string(),
            service_version: rng.random_range(0..10).to_string(),
            service_environment: "test".to_string(),
        }
    }

    pub fn fill_values(&self, values: &mut Vec<api::v1::Value>) {
        let tags = [
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.hostname.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.region.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.datacenter.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.rack.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.os.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.arch.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.team.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.service.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.service_version.clone())),
            },
            api::v1::Value {
                value_data: Some(ValueData::StringValue(self.service_environment.clone())),
            },
        ];
        for tag in tags {
            values.push(tag);
        }
    }
}

pub struct CpuDataGenerator {
    pub metadata: RegionMetadataRef,
    column_schemas: Vec<api::v1::ColumnSchema>,
    hosts: Vec<Host>,
    start_sec: i64,
    end_sec: i64,
}

impl CpuDataGenerator {
    pub fn new(
        metadata: RegionMetadataRef,
        num_hosts: usize,
        start_sec: i64,
        end_sec: i64,
    ) -> Self {
        let column_schemas = region_metadata_to_row_schema(&metadata);
        Self {
            metadata,
            column_schemas,
            hosts: Self::generate_hosts(num_hosts),
            start_sec,
            end_sec,
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = KeyValues> + '_ {
        // point per 10s.
        (self.start_sec..self.end_sec)
            .step_by(10)
            .enumerate()
            .map(|(seq, ts)| self.build_key_values(seq, ts))
    }

    pub fn build_key_values(&self, seq: usize, current_sec: i64) -> KeyValues {
        let rows = self
            .hosts
            .iter()
            .map(|host| {
                let mut rng = rand::rng();
                let mut values = Vec::with_capacity(21);
                values.push(api::v1::Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(current_sec * 1000)),
                });
                host.fill_values(&mut values);
                for _ in 0..10 {
                    values.push(api::v1::Value {
                        value_data: Some(ValueData::F64Value(Self::random_f64(&mut rng))),
                    });
                }
                Row { values }
            })
            .collect();
        let mutation = api::v1::Mutation {
            op_type: api::v1::OpType::Put as i32,
            sequence: seq as u64,
            rows: Some(Rows {
                schema: self.column_schemas.clone(),
                rows,
            }),
            write_hint: None,
        };

        KeyValues::new(&self.metadata, mutation).unwrap()
    }

    pub fn random_host_filter(&self) -> Predicate {
        let host = self.random_hostname();
        let expr = Expr::Column(Column::from_name("hostname")).eq(lit(host));
        Predicate::new(vec![expr])
    }

    pub fn random_host_filter_exprs(&self) -> Vec<Expr> {
        let host = self.random_hostname();
        vec![Expr::Column(Column::from_name("hostname")).eq(lit(host))]
    }

    pub fn random_hostname(&self) -> String {
        let mut rng = rand::rng();
        self.hosts.choose(&mut rng).unwrap().hostname.clone()
    }

    pub fn random_f64(rng: &mut ThreadRng) -> f64 {
        let base: u32 = rng.random_range(30..95);
        base as f64
    }

    pub fn generate_hosts(num_hosts: usize) -> Vec<Host> {
        (0..num_hosts).map(Host::random_with_id).collect()
    }
}

/// Creates a metadata for TSBS cpu-like table.
pub fn cpu_metadata() -> RegionMetadata {
    let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
    builder.push_column_metadata(ColumnMetadata {
        column_schema: ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        ),
        semantic_type: SemanticType::Timestamp,
        column_id: 0,
    });
    let mut column_id = 1;
    let tags = [
        "hostname",
        "region",
        "datacenter",
        "rack",
        "os",
        "arch",
        "team",
        "service",
        "service_version",
        "service_environment",
    ];
    for tag in tags {
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(tag, ConcreteDataType::string_datatype(), true),
            semantic_type: SemanticType::Tag,
            column_id,
        });
        column_id += 1;
    }
    let fields = [
        "usage_user",
        "usage_system",
        "usage_idle",
        "usage_nice",
        "usage_iowait",
        "usage_irq",
        "usage_softirq",
        "usage_steal",
        "usage_guest",
        "usage_guest_nice",
    ];
    for field in fields {
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(field, ConcreteDataType::float64_datatype(), true),
            semantic_type: SemanticType::Field,
            column_id,
        });
        column_id += 1;
    }
    builder.primary_key(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    builder.build().unwrap()
}

/// Runs the production Narthex sample reader against generated dense SST blocks.
pub struct DenseReadAheadBench {
    reader: crate::series_index::samples::reader::SamplesReader,
    request: crate::series_index::format::SamplesReadRequest,
}

impl DenseReadAheadBench {
    /// Writes a fixture to an in-memory store and verifies the selected samples.
    pub async fn new(scattered: bool) -> Self {
        use std::collections::BTreeSet;
        use std::sync::Arc;

        use datatypes::arrow::array::{
            BinaryArray, Float64Array, TimestampMillisecondArray, UInt8Array, UInt64Array,
        };
        use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use datatypes::arrow::record_batch::RecordBatch;
        use datatypes::prelude::ConcreteDataType;
        use futures::TryStreamExt;
        use mito_codec::row_converter::SparseOffsetsCache;
        use object_store::ObjectStore;
        use store_api::codec::PrimaryKeyEncoding;
        use store_api::storage::FileId;

        use crate::series_index::format::{FormatWriter, SamplesFormatReader, SamplesReadRequest};
        use crate::series_index::identity::ExactSeriesKey;
        use crate::series_index::samples::reader::SamplesReader;
        use crate::series_index::samples::writer::SamplesWriter;
        use crate::sst::file::{
            FileFormat, FileHandle, FileMeta, NarthexPartMeta, NarthexSamplesMeta,
        };
        use crate::test_util::{new_noop_file_purger, sst_util};

        const REGION_DIR: &str = "table/region/";
        const SERIES: u64 = 260;
        const POINTS: usize = 32;

        let mut meta = sst_util::sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
        meta.column_metadatas
            .iter_mut()
            .find(|c| c.column_id == 2)
            .unwrap()
            .column_schema
            .data_type = ConcreteDataType::float64_datatype();
        let meta = Arc::new(meta);
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let file_id = FileId::random();
        let prefix = crate::sst::location::narthex_file_dir(REGION_DIR, file_id);
        let mut writer = SamplesWriter::new(
            Default::default(),
            meta.clone(),
            store.clone(),
            &prefix,
            file_id,
            file_id,
        )
        .unwrap();
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("field_0", DataType::Float64, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("__primary_key", DataType::Binary, false),
            Field::new("__sequence", DataType::UInt64, false),
            Field::new("__op_type", DataType::UInt8, false),
        ]));
        let times = Arc::new(TimestampMillisecondArray::from_iter_values(
            0..POINTS as i64,
        ));
        let seq = Arc::new(UInt64Array::from(vec![1; POINTS]));
        let op = Arc::new(UInt8Array::from(vec![0; POINTS]));
        let mut expected = Vec::new();
        let mut offsets = SparseOffsetsCache::new();
        for id in 0..SERIES {
            let key = sst_util::new_sparse_primary_key(&["a", "b"], &meta, 1, id);
            let values = Arc::new(Float64Array::from_iter_values(
                (0..POINTS).map(|point| id as f64 + point as f64 * 0.25),
            ));
            let keys = Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(
                key.as_slice(),
                POINTS,
            )));
            let batch = RecordBatch::try_new(
                input_schema.clone(),
                vec![values.clone(), times.clone(), keys, seq.clone(), op.clone()],
            )
            .unwrap();
            writer.write(&batch).await.unwrap();
            if !scattered || id % 7 == 0 {
                expected.push((
                    ExactSeriesKey::from_sparse_key(&key, &mut offsets).unwrap(),
                    values,
                ));
            }
        }
        let artifact = Box::new(writer).finish().await.unwrap();
        let (manifest, parts) = artifact.objects.split_first().unwrap();
        let handle = FileHandle::new(
            FileMeta {
                region_id: meta.region_id,
                file_id,
                file_size: manifest.file_size + parts.iter().map(|p| p.file_size).sum::<u64>(),
                format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
                    manifest_size: manifest.file_size,
                    parts: parts
                        .iter()
                        .map(|p| NarthexPartMeta {
                            file_size: p.file_size,
                        })
                        .collect(),
                })),
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let reader = SamplesReader::open_cached(store, handle, REGION_DIR, None)
            .await
            .unwrap();
        let request = SamplesReadRequest {
            projection: ["ts", "__sequence", "__op_type", "field_0"]
                .map(str::to_owned)
                .to_vec(),
            keys: scattered.then(|| {
                expected
                    .iter()
                    .map(|(key, _)| key.clone())
                    .collect::<BTreeSet<_>>()
            }),
            ..Default::default()
        };
        let batches: Vec<_> = reader
            .read(request.clone())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), expected.len());
        for (batch, (key, values)) in batches.iter().zip(expected) {
            assert_eq!(batch.key, key);
            assert_eq!(
                batch.column(0).as_ref(),
                times.as_ref() as &dyn datatypes::arrow::array::Array
            );
            assert_eq!(
                batch.column(1).as_ref(),
                seq.as_ref() as &dyn datatypes::arrow::array::Array
            );
            assert_eq!(
                batch.column(2).as_ref(),
                op.as_ref() as &dyn datatypes::arrow::array::Array
            );
            assert_eq!(
                batch.column(3).as_ref(),
                values.as_ref() as &dyn datatypes::arrow::array::Array
            );
        }
        Self { reader, request }
    }

    /// Drains one scan of the selected sample blocks.
    pub async fn read(&self) {
        use futures::TryStreamExt;

        use crate::series_index::format::SamplesFormatReader;
        let mut stream = self.reader.read(self.request.clone()).unwrap();
        while let Some(batch) = stream.try_next().await.unwrap() {
            std::hint::black_box(batch);
        }
    }
}
