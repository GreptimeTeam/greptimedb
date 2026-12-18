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

use arrow::array::{
    ArrayRef, DictionaryArray, Float64Array, Int32Array, ListArray, StringArray, StructArray,
    UInt32Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{Field, Schema, UInt32Type};
use bytes::Bytes;
use common_error::status_code::StatusCode;
use common_recordbatch::{
    RecordBatch as GreptimeRecordBatch, RecordBatches, SendableRecordBatchStream,
};
use datafusion::execution::DiskManager;
use datafusion::execution::disk_manager::DiskManagerBuilder;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion_common::config::SpillCompression;
use table::test_util::EmptyTable;
use table::test_util::table_info::test_table_info;

use super::*;
use crate::statement::export_logical_tables::memory::{ExportMemory, ExportMemoryLimits};
use crate::statement::export_logical_tables::writers::ExportWriteBudget;

/// Resources that exports of a process share.
pub(crate) struct TestResources {
    pub(crate) memory: Arc<ExportMemory>,
    pub(crate) disk: Arc<DiskManager>,
    pub(crate) compression: SpillCompression,
    limits: ExportMemoryLimits,
}

impl TestResources {
    pub(crate) fn new(limits: ExportMemoryLimits, disk: DiskManagerBuilder) -> Self {
        Self {
            memory: ExportMemory::new(limits),
            disk: Arc::new(disk.build().unwrap()),
            compression: SpillCompression::Uncompressed,
            limits,
        }
    }

    pub(crate) async fn exporter(
        &self,
        unit: &LogicalTableExport,
        destination: LogicalExportDestination,
        limits: LogicalTableExportLimits,
        token: &CancellationToken,
    ) -> Result<TableExporter> {
        TableExporter::try_new(
            unit.logical_tables.clone(),
            destination,
            limits,
            self.memory.clone(),
            self.disk.clone(),
            self.compression,
            token,
        )
        .await
    }

    pub(crate) async fn export(
        &self,
        unit: &LogicalTableExport,
        stream: SendableRecordBatchStream,
        destination: LogicalExportDestination,
        limits: LogicalTableExportLimits,
        token: &CancellationToken,
    ) -> Result<LogicalTableExportSummary> {
        self.exporter(unit, destination, limits, token)
            .await?
            .export(stream)
            .await
    }

    /// Asserts that no export holds memory or files.
    pub(crate) fn assert_idle(&self) {
        assert_eq!(self.memory.in_use(), (0, 0, 0));
        assert_eq!(self.memory.available_fds(), self.limits.export_files);
        assert_eq!(self.memory.available_pack_files(), self.limits.pack_files);
        assert_eq!(self.disk.used_disk_space(), 0);
        assert_eq!(self.disk.spilling_progress().active_files_count, 0);
    }
}

/// Limits that small exports do not reach.
pub(crate) const AMPLE: ExportMemoryLimits = ExportMemoryLimits {
    batch_bytes: 128 * 1024 * 1024,
    encode_bytes: 256 * 1024 * 1024,
    output_bytes: 128 * 1024 * 1024,
    encode_workers: 4,
    export_files: 192,
    pack_files: 64,
};

impl Default for TestResources {
    fn default() -> Self {
        Self::new(AMPLE, DiskManagerBuilder::default())
    }
}

/// Exports to one file per table, and checks that all resources are released.
async fn export_stream(
    unit: &LogicalTableExport,
    stream: SendableRecordBatchStream,
    store: &ObjectStore,
    limits: LogicalTableExportLimits,
    token: &CancellationToken,
) -> Result<LogicalTableExportSummary> {
    let destination = LogicalExportDestination::Object(store.clone());
    let resources = TestResources::default();
    let result = resources
        .export(unit, stream, destination, limits, token)
        .await;
    resources.assert_idle();
    result
}

pub(crate) fn table(id: u32, name: &str, fields: Vec<Field>, physical: bool) -> TableRef {
    let schema = Arc::new(datatypes::schema::Schema::try_from(Schema::new(fields)).unwrap());
    let mut info = test_table_info(id, name, "public", "greptime", schema);
    info.meta.engine = METRIC_ENGINE_NAME.into();
    let (key, value) = if physical {
        (PHYSICAL_TABLE_METADATA_KEY, "")
    } else {
        (LOGICAL_TABLE_METADATA_KEY, "phy")
    };
    info.meta
        .options
        .extra_options
        .insert(key.into(), value.into());
    EmptyTable::from_table_info(&info)
}

fn export_limits() -> LogicalTableExportLimits {
    let mut limits = LogicalTableExportLimits::default();
    limits.writer.row_group_rows = 1;
    limits
}

fn unit() -> LogicalTableExport {
    let ts = Field::new(
        "ts",
        DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
        false,
    );
    let host = Field::new("host", DataType::Utf8, true);
    let a = Field::new("a", DataType::Float64, true);
    let b = Field::new("b", DataType::Float64, true);
    let physical = table(
        1024,
        "phy",
        vec![
            Field::new(TABLE_ID, DataType::UInt32, false),
            ts.clone(),
            host.clone(),
            a.clone(),
            b.clone(),
        ],
        true,
    );
    let tables = vec![
        table(
            1025,
            "cpu.v1",
            vec![host.clone(), a.clone(), ts.clone()],
            false,
        ),
        table(1026, "empty", vec![ts.clone(), a], false),
        table(1027, "requests", vec![ts, b, host], false),
    ];
    LogicalTableExport::try_new(physical, &tables).unwrap()
}

fn batch(ids: Vec<Option<u32>>, hosts: Vec<Option<&str>>) -> RecordBatch {
    use arrow::array::TimestampMillisecondArray;
    let rows = ids.len();
    let host: DictionaryArray<UInt32Type> = hosts.into_iter().collect();
    RecordBatch::try_from_iter_with_nullable([
        (TABLE_ID, Arc::new(UInt32Array::from(ids)) as ArrayRef, true),
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![100; rows])),
            false,
        ),
        ("host", Arc::new(host), true),
        (
            "a",
            Arc::new(Float64Array::from(vec![Some(1.5); rows])),
            true,
        ),
        ("b", Arc::new(Float64Array::from(vec![None; rows])), true),
    ])
    .unwrap()
}

pub(crate) fn stream(batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
    let schema = Arc::new(datatypes::schema::Schema::try_from(batches[0].schema()).unwrap());
    let batches = batches
        .into_iter()
        .map(|batch| GreptimeRecordBatch::from_df_record_batch(schema.clone(), batch))
        .collect();
    RecordBatches::try_new(schema, batches).unwrap().as_stream()
}

pub(crate) async fn read(store: &ObjectStore, path: &str) -> (SchemaRef, Vec<RecordBatch>) {
    let bytes = store.read(path).await.unwrap().to_bytes();
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let schema = builder.schema().clone();
    (
        schema,
        builder
            .build()
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap(),
    )
}

#[tokio::test]
async fn single_table_plan_filters_other_routing_ids_before_export() {
    let mut unit = unit();
    Arc::get_mut(&mut unit.logical_tables)
        .unwrap()
        .retain(|id, _| *id == 1025);
    let schema = unit.physical_table.schema();
    let input = expand_export_batch(
        &batch(
            vec![Some(1027), Some(1025), Some(1024), Some(1025), Some(1026)],
            vec![
                Some("other"),
                Some("selected-a"),
                None,
                Some("selected-b"),
                None,
            ],
        ),
        schema.arrow_schema().clone(),
    )
    .unwrap();
    unit.physical_table = table::test_util::MemTable::table(
        "phy",
        GreptimeRecordBatch::from_df_record_batch(schema, input),
    );
    let context = datafusion::prelude::SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new().with_target_partitions(4),
    );
    let batches = context
        .execute_logical_plan(unit.build_plan(None).unwrap())
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
    let summary = export_stream(
        &unit,
        stream(batches),
        &store,
        LogicalTableExportLimits::default(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(summary.rows, 2);
    assert_eq!(summary.files, 1);
    let (_, output) = read(&store, "cpu.v1.parquet").await;
    let hosts = output
        .iter()
        .flat_map(|batch| batch.column(0).as_string::<i32>().iter())
        .collect::<Vec<_>>();
    assert_eq!(hosts, vec![Some("selected-a"), Some("selected-b")]);
}

#[tokio::test]
async fn dictionary_null_values_write_the_logical_parquet_schema() {
    let input = batch(vec![Some(1025); 4], vec![Some("placeholder"); 4]);
    let mut columns = input.columns().to_vec();
    columns[2] = Arc::new(
        DictionaryArray::<UInt32Type>::try_new(
            UInt32Array::from(vec![Some(0), Some(1), None, Some(0)]),
            Arc::new(StringArray::from(vec![Some("host"), None])),
        )
        .unwrap(),
    );
    let input = RecordBatch::try_new(input.schema(), columns).unwrap();
    let unit = unit();
    let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
    let summary = export_stream(
        &unit,
        stream(vec![input]),
        &store,
        LogicalTableExportLimits::default(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(summary.rows, 4);
    let (schema, output) = read(&store, "cpu.v1.parquet").await;
    assert_eq!(schema.fields(), unit.logical_tables[&1025].schema.fields());
    let hosts = output
        .iter()
        .flat_map(|batch| batch.column(0).as_string::<i32>().iter())
        .collect::<Vec<_>>();
    assert_eq!(hosts, vec![Some("host"), None, None, Some("host")]);
}

#[test]
fn conversion_keeps_dictionaries_that_parquet_accepts() {
    let input = batch(vec![Some(1025); 8], vec![Some("host"); 8])
        .project(&[2, 3, 1])
        .unwrap();
    let schema = unit().logical_tables[&1025].schema.clone();
    let output = convert_rows(&input.slice(1, 7), &schema).unwrap();
    assert_eq!(output.num_rows(), 7);
    let values = |batch: &RecordBatch| {
        let dictionary = batch.column(0).as_dictionary::<UInt32Type>();
        dictionary.values().clone()
    };
    assert!(Arc::ptr_eq(&values(&input), &values(&output)));
}

#[test]
fn dictionary_size_bound_limits_inline_work() {
    let values = (0..1025).map(|i| format!("host-{i}")).collect::<Vec<_>>();
    let dictionary = DictionaryArray::<UInt32Type>::new(
        UInt32Array::from(vec![0; 2048]),
        Arc::new(StringArray::from_iter_values(values.iter())),
    );
    let input = RecordBatch::try_from_iter([("host", Arc::new(dictionary) as ArrayRef)]).unwrap();
    assert!(
        estimate_batch_bytes_upper_bound(&input, 2048, &[])
            .unwrap()
            .is_none()
    );
    assert_eq!(
        rows_within_budget(&input, 0, 2048, 128, &[]).unwrap(),
        (3, 114)
    );
}

#[tokio::test]
async fn narrow_batches_share_row_groups() {
    let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
    let batches = (0..8)
        .map(|_| batch(vec![Some(1025); 8192], vec![Some("host"); 8192]))
        .collect();
    let summary = export_stream(
        &unit(),
        stream(batches),
        &store,
        LogicalTableExportLimits::default(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(summary.rows, 65536);
    let bytes = store.read("cpu.v1.parquet").await.unwrap().to_bytes();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), 1);
    let rows: usize = reader
        .build()
        .unwrap()
        .map(|batch| batch.unwrap().num_rows())
        .sum();
    assert_eq!(rows, summary.rows);
}

#[tokio::test]
async fn expanded_dictionary_values_bound_row_groups() {
    // The scan has the value once, but it counts for every row that refers to it.
    let host = "x".repeat(4096);
    let input = batch(vec![Some(1025); 100], vec![Some(host.as_str()); 100]);
    let limits = LogicalTableExportLimits {
        conversion_bytes: 64 * 1024,
        ..Default::default()
    };
    let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
    export_stream(
        &unit(),
        stream(vec![input]),
        &store,
        limits,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let bytes = store.read("cpu.v1.parquet").await.unwrap().to_bytes();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let row_groups = reader.metadata().row_groups().iter();
    let rows = row_groups.map(|group| group.num_rows()).collect::<Vec<_>>();
    assert_eq!(rows, [15, 15, 15, 15, 15, 15, 10]);
    for batch in reader.build().unwrap() {
        let batch = batch.unwrap();
        let hosts = batch.column(0).as_string::<i32>();
        assert!(hosts.iter().all(|value| value == Some(host.as_str())));
    }
}

#[tokio::test]
async fn packed_destination_reuses_backend_with_local_access_disabled() {
    use common_datasource::packed_snapshot::{PACK_INDEX_FILE, PackIndex};
    use common_datasource::packed_writer::PackedWriter;

    let directory = common_test_util::temp_dir::create_temp_dir("packed_metric_destination");
    let location = url::Url::from_directory_path(directory.path()).unwrap();
    let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
        .unwrap()
        .build_operator();
    let connection = HashMap::new();
    let access = LocalFileAccess::Disabled;
    let written = Arc::new(AtomicU64::new(0));
    let result = LogicalExportDestination::new(
        location.as_str(),
        &connection,
        &access,
        &RemoteStorageAccess::unrestricted(),
        None,
        &written,
    )
    .await;
    assert!(matches!(
        result,
        Err(error::Error::BuildBackend {
            source: common_datasource::error::Error::LocalFileAccessDisabled { .. },
            ..
        })
    ));

    let packed = PackedWriter::new(store.clone()).unwrap();
    let destination = LogicalExportDestination::new(
        location.as_str(),
        &connection,
        &access,
        &RemoteStorageAccess::unrestricted(),
        Some(packed.clone()),
        &written,
    )
    .await
    .unwrap();
    let token = CancellationToken::new();
    let summary = TestResources::default()
        .export(
            &unit(),
            stream(vec![batch(vec![Some(1025)], vec![Some("a")])]),
            destination,
            export_limits(),
            &token,
        )
        .await
        .unwrap();
    assert_eq!(summary.rows, 1);
    assert_eq!(summary.files, 3);
    packed.finish(&token).await.unwrap();
    let index: PackIndex =
        serde_json::from_slice(&store.read(PACK_INDEX_FILE).await.unwrap().to_bytes()).unwrap();
    index
        .validate_membership(["cpu.v1", "empty", "requests"])
        .unwrap();
    // Every stream the unit handed to the pack is counted once.
    assert_eq!(
        written.load(std::sync::atomic::Ordering::Relaxed),
        index.tables.iter().map(|table| table.length).sum::<u64>()
    );
}

#[tokio::test]
async fn routes_across_batches_and_writes_empty_files() {
    let unit = unit();
    let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
    let batches = vec![
        batch(vec![Some(1025), Some(1025)], vec![Some(""), None]),
        batch(
            vec![Some(1025), Some(1027), Some(1028)],
            vec![Some("a"), Some("b"), Some("unselected")],
        ),
    ];
    let result = export_stream(
        &unit,
        stream(batches),
        &store,
        export_limits(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        result,
        LogicalTableExportSummary {
            rows: 4,
            skipped_rows: 1,
            files: 3
        }
    );
    let (schema, cpu) = read(&store, "cpu.v1.parquet").await;
    assert_eq!(schema.fields(), unit.logical_tables[&1025].schema.fields());
    let values: Vec<_> = cpu
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_string::<i32>()
                .iter()
                .map(|s| s.map(str::to_owned))
        })
        .collect();
    assert_eq!(values, vec![Some("".into()), None, Some("a".into())]);
    let (schema, empty) = read(&store, "empty.parquet").await;
    assert_eq!(schema.fields(), unit.logical_tables[&1026].schema.fields());
    assert!(empty.is_empty());
    let (schema, requests) = read(&store, "requests.parquet").await;
    assert_eq!(schema.fields(), unit.logical_tables[&1027].schema.fields());
    assert_eq!(requests[0].column(1).null_count(), 1);
}

#[test]
fn zero_limits_are_rejected() {
    LogicalTableExportLimits::default().validate().unwrap();
    let clear: [fn(&mut LogicalTableExportLimits); 6] = [
        |limits| limits.input_batch_bytes = 0,
        |limits| limits.conversion_bytes = 0,
        |limits| limits.row_group_memory_bytes = 0,
        |limits| limits.writer.row_group_rows = 0,
        |limits| limits.writer.flush_threshold_bytes = 0,
        |limits| limits.writer.max_row_groups = 0,
    ];
    for clear in clear {
        let mut limits = LogicalTableExportLimits::default();
        clear(&mut limits);
        let result = limits.validate();
        assert!(
            matches!(result, Err(error::Error::InvalidLogicalTableExport { .. })),
            "{limits:?}"
        );
    }
}

#[tokio::test]
async fn rejects_invalid_ids_and_resource_exhaustion() {
    let unit = unit();
    for (batches, limits, message) in [
        (
            vec![batch(vec![None], vec![None])],
            LogicalTableExportLimits::default(),
            "null __table_id",
        ),
        (
            vec![batch(vec![Some(1025)], vec![Some("a")])],
            LogicalTableExportLimits {
                input_batch_bytes: 1,
                ..Default::default()
            },
            "input byte budget",
        ),
        (
            vec![batch(vec![Some(1025)], vec![Some("too big")])],
            LogicalTableExportLimits {
                conversion_bytes: 1,
                ..Default::default()
            },
            "one expanded logical row",
        ),
    ] {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let err = export_stream(
            &unit,
            stream(batches),
            &store,
            limits,
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains(message), "{err}");
    }
}

#[tokio::test]
async fn existing_outputs_are_not_overwritten() {
    let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
    store.write("cpu.v1.parquet", "keep").await.unwrap();
    let err = export_stream(
        &unit(),
        stream(vec![batch(vec![Some(1025)], vec![None])]),
        &store,
        LogicalTableExportLimits::default(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();
    let status = common_error::ext::ErrorExt::status_code(&err);
    assert_eq!(status, StatusCode::InvalidArguments);
    assert_eq!(
        store.read("cpu.v1.parquet").await.unwrap().to_bytes(),
        Bytes::from_static(b"keep")
    );
}

#[test]
fn repeated_dictionary_budget_preserves_null_and_offset_charges() {
    let host = "x".repeat(64);
    let input = batch(vec![Some(1025); 8], vec![Some(host.as_str()); 8])
        .project(&[2, 4, 1])
        .unwrap();
    // Each row charges 96 bytes for the dictionary value, 32 for null, and 24 for time.
    assert_eq!(rows_within_budget(&input, 0, 8, 1215, &[]).unwrap().0, 7);
    let (rows, estimated) = rows_within_budget(&input, 0, 8, 1280, &[]).unwrap();
    assert_eq!(rows, 8);
    assert!((1216..=1280).contains(&estimated));
}

#[test]
fn dictionary_and_nested_histogram_values_are_bounded_before_expansion() {
    let dictionary = DictionaryArray::<UInt32Type>::try_new(
        UInt32Array::from(vec![0, 0, 0]),
        Arc::new(StringArray::from(vec!["x".repeat(4096)])),
    )
    .unwrap();
    let nested = ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        OffsetBuffer::new(vec![0i32, 2, 3, 5].into()),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
        None,
    );
    let histogram = StructArray::from(vec![(
        Arc::new(Field::new("buckets", nested.data_type().clone(), true)),
        Arc::new(nested) as ArrayRef,
    )]);
    let batch = RecordBatch::try_from_iter([
        ("tag", Arc::new(dictionary) as ArrayRef),
        ("histogram", Arc::new(histogram)),
    ])
    .unwrap();
    assert_eq!(rows_within_budget(&batch, 0, 3, 4300, &[]).unwrap().0, 1);
    // The dictionary and container overhead fit; the nested list elements do not.
    assert!(rows_within_budget(&batch, 0, 3, 4180, &[]).is_err());
    assert_eq!(rows_within_budget(&batch, 0, 3, 15000, &[]).unwrap().0, 3);
}

#[test]
fn validates_selected_schemas_and_projects_only_selected_columns() {
    let unit = unit();
    let selected = table(
        1025,
        "only",
        vec![Field::new("a", DataType::Float64, true)],
        false,
    );
    let one =
        LogicalTableExport::try_new(unit.physical_table.clone(), std::slice::from_ref(&selected))
            .unwrap();
    assert_eq!(one.scan_projection, vec![0, 3]);
    assert_eq!(one.logical_tables[&1025].projection, vec![1]);
    let LogicalPlan::Filter(filter) = one.build_plan(None).unwrap() else {
        panic!("single-table export must filter the routing key without sorting");
    };
    let datafusion_expr::Expr::BinaryExpr(predicate) = filter.predicate else {
        panic!("expected table-id equality");
    };
    assert_eq!(predicate.op, datafusion_expr::Operator::Eq);
    assert!(matches!(
        predicate.left.as_ref(),
        datafusion_expr::Expr::Column(column) if column.name == TABLE_ID
    ));
    assert!(matches!(
        predicate.right.as_ref(),
        datafusion_expr::Expr::Literal(datafusion_common::ScalarValue::UInt32(Some(1025)), _)
    ));
    assert!(matches!(
        unit.build_plan(None).unwrap(),
        LogicalPlan::TableScan(_)
    ));
    assert!(
        LogicalTableExport::try_new(unit.physical_table.clone(), &[selected.clone(), selected])
            .is_err()
    );
    let wrong_type = table(
        1030,
        "wrong",
        vec![Field::new("a", DataType::Int32, true)],
        false,
    );
    assert!(LogicalTableExport::try_new(unit.physical_table, &[wrong_type]).is_err());
}

#[tokio::test]
async fn cancellation_drops_input_and_aborts_active_upload() {
    let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
    let unit = unit();
    let batch = batch(vec![Some(1025)], vec![Some("a")]);
    let schema = batch.schema();
    let token = CancellationToken::new();
    let trigger = token.clone();
    let batches = async_stream::stream! {
        yield Ok(batch);
        // Resuming the source proves the previous batch reached the writer.
        trigger.cancel();
        std::future::pending::<()>().await;
    };
    let df_stream =
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, batches);
    let stream =
        common_recordbatch::adapter::RecordBatchStreamAdapter::try_new(Box::pin(df_stream))
            .unwrap();
    let result = export_stream(&unit, Box::pin(stream), &store, export_limits(), &token).await;
    assert!(matches!(
        result,
        Err(error::Error::LogicalTableExportCancelled { .. })
    ));
    assert!(!store.exists("cpu.v1.parquet").await.unwrap());
    assert!(!store.exists("empty.parquet").await.unwrap());
}

#[tokio::test]
async fn supported_metric_types_parquet_roundtrip() {
    fn sample(data_type: &DataType) -> ArrayRef {
        match data_type {
            DataType::Struct(fields) => Arc::new(StructArray::new(
                fields.clone(),
                fields.iter().map(|f| sample(f.data_type())).collect(),
                None,
            )),
            DataType::List(field) => Arc::new(ListArray::new(
                field.clone(),
                OffsetBuffer::new(vec![0i32, 1, 2].into()),
                sample(field.data_type()),
                None,
            )),
            DataType::Int32 => Arc::new(Int32Array::from(vec![Some(1), None])),
            DataType::Int64 => Arc::new(arrow::array::Int64Array::from(vec![Some(2), None])),
            DataType::Float64 => Arc::new(Float64Array::from(vec![Some(3.5), None])),
            DataType::Timestamp(_, _) => {
                Arc::new(arrow::array::TimestampMillisecondArray::from(vec![
                    Some(4),
                    None,
                ]))
            }
            other => panic!("unexpected histogram field {other}"),
        }
    }
    use common_datasource::file_format::parquet::packed_reader::{
        PackReadWindows, PackedParquetReader,
    };
    use common_datasource::packed_snapshot::{PACK_INDEX_FILE, PackIndex};
    use common_datasource::packed_writer::PackedWriter;
    use datafusion::parquet::arrow::ParquetRecordBatchStreamBuilder;
    use futures::TryStreamExt;

    let timestamps: [ArrayRef; 4] = [
        Arc::new(arrow::array::TimestampSecondArray::from(vec![4, 5])),
        Arc::new(arrow::array::TimestampMillisecondArray::from(vec![4, 5])),
        Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![4, 5])),
        Arc::new(arrow::array::TimestampNanosecondArray::from(vec![4, 5])),
    ];
    let values = [
        Arc::new(Float64Array::from(vec![Some(3.5), None])) as ArrayRef,
        sample(&common_query::native_histogram::native_histogram_arrow_type()),
    ];
    for timestamp in timestamps {
        for value in &values {
            let logical = RecordBatch::try_from_iter_with_nullable([
                ("ts", timestamp.clone(), false),
                (
                    "host",
                    Arc::new(StringArray::from(vec![Some(""), None])) as ArrayRef,
                    true,
                ),
                ("value", value.clone(), true),
            ])
            .unwrap();
            let mut fields = vec![Field::new(TABLE_ID, DataType::UInt32, false)];
            fields.extend(logical.schema().fields().iter().map(|f| f.as_ref().clone()));
            let unit = LogicalTableExport::try_new(
                table(1024, "phy", fields.clone(), true),
                &[table(1025, "metric", fields[1..].to_vec(), false)],
            )
            .unwrap();
            let mut columns = vec![Arc::new(UInt32Array::from(vec![1025; 2])) as ArrayRef];
            columns.extend_from_slice(logical.columns());
            let input = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
            for packed in [false, true] {
                let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
                let writer = packed.then(|| PackedWriter::new(store.clone()).unwrap());
                let destination = match &writer {
                    Some(writer) => LogicalExportDestination::Packed {
                        writer: writer.clone(),
                        written: Arc::default(),
                    },
                    None => LogicalExportDestination::Object(store.clone()),
                };
                let summary = TestResources::default()
                    .export(
                        &unit,
                        stream(vec![input.clone()]),
                        destination,
                        export_limits(),
                        &CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                assert_eq!(summary.rows, 2);
                let batches = if let Some(writer) = writer {
                    writer.finish(&CancellationToken::new()).await.unwrap();
                    let index: PackIndex = serde_json::from_slice(
                        &store.read(PACK_INDEX_FILE).await.unwrap().to_bytes(),
                    )
                    .unwrap();
                    index.validate_membership(["metric"]).unwrap();
                    let entry = &index.tables[0];
                    let object = &index.objects[0];
                    let reader = PackedParquetReader::new(
                        PackReadWindows::new(store.clone()),
                        object.path.clone(),
                        object.length,
                        entry.offset,
                        entry.length,
                    )
                    .unwrap();
                    ParquetRecordBatchStreamBuilder::new(reader)
                        .await
                        .unwrap()
                        .build()
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap()
                } else {
                    read(&store, "metric.parquet").await.1
                };
                assert_eq!(batches[0].schema().fields(), logical.schema().fields());
                assert_eq!(
                    arrow::compute::concat_batches(&logical.schema(), &batches).unwrap(),
                    logical
                );
            }
        }
    }
}

struct PausedFileWriter {
    inner: Option<object_store::layers::mock::oio::Writer>,
    paused: bool,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl object_store::layers::mock::oio::Write for PausedFileWriter {
    async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
        if self.paused {
            return self.inner.as_mut().unwrap().write(bytes).await;
        }
        self.paused = true;
        let mut inner = self.inner.take().unwrap();
        let started = self.started.clone();
        let release = self.release.clone();
        // Like SecureFs's blocking open, this task survives a dropped I/O future.
        let (inner, result) = tokio::spawn(async move {
            started.notify_one();
            release.notified().await;
            let result = inner.write(bytes).await;
            (inner, result)
        })
        .await
        .unwrap();
        self.inner = Some(inner);
        result
    }

    async fn close(&mut self) -> object_store::Result<object_store::layers::mock::Metadata> {
        self.inner.as_mut().unwrap().close().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        match self.inner.as_mut() {
            Some(inner) => inner.abort().await,
            None => Err(object_store::Error::new(
                object_store::ErrorKind::Unsupported,
                "open is pending",
            )),
        }
    }
}

#[tokio::test]
async fn cancellation_drains_storage_and_preserves_committed_files() {
    for (large, packed) in [(false, false), (true, false), (false, true)] {
        use object_store::layers::mock::{MockLayerBuilder, MockWriterFactory};
        let directory = common_test_util::temp_dir::create_temp_dir("metric_export_pending_open");
        let access =
            common_datasource::object_store::LocalFileAccess::sandboxed(directory.path()).unwrap();
        let store = build_backend_for_write(
            &format!("{}/", directory.path().display()),
            &HashMap::new(),
            &access,
            &RemoteStorageAccess::unrestricted(),
        )
        .await
        .unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let factory: MockWriterFactory = Arc::new({
            let started = started.clone();
            let release = release.clone();
            move |_, _, inner| {
                Box::new(PausedFileWriter {
                    inner: Some(inner),
                    paused: false,
                    started: started.clone(),
                    release: release.clone(),
                })
            }
        });
        let store = store.layer(
            MockLayerBuilder::default()
                .writer_factory(factory)
                .build()
                .unwrap(),
        );
        let store = store.layer(object_store::layers::CapabilityOverrideLayer::new(
            move |capability| {
                if packed {
                    capability.with_write_multi_max_size(Some(256))
                } else {
                    capability
                }
            },
        ));
        let packed = packed
            .then(|| common_datasource::packed_writer::PackedWriter::new(store.clone()).unwrap());
        let cancellation = CancellationToken::new();
        let (unit, input) = if large {
            let field = Field::new("value", DataType::Utf8, true);
            let unit = LogicalTableExport::try_new(
                table(
                    1024,
                    "phy",
                    vec![Field::new(TABLE_ID, DataType::UInt32, false), field.clone()],
                    true,
                ),
                &[table(1025, "cpu.v1", vec![field], false)],
            )
            .unwrap();
            let mut state = 17u64;
            let strings = (0..512)
                .map(|_| {
                    (0..32768)
                        .map(|_| {
                            state ^= state << 13;
                            state ^= state >> 7;
                            state ^= state << 17;
                            char::from(b' ' + (state % 95) as u8)
                        })
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            let input = RecordBatch::try_from_iter([
                (
                    TABLE_ID,
                    Arc::new(UInt32Array::from(vec![1025; 512])) as ArrayRef,
                ),
                ("value", Arc::new(StringArray::from(strings))),
            ])
            .unwrap();
            (unit, input)
        } else {
            (unit(), batch(vec![Some(1025)], vec![Some("a")]))
        };
        // One worker writes one small file at a time, so that one file is paused.
        let limits = ExportMemoryLimits {
            encode_workers: 1,
            ..AMPLE
        };
        let resources = TestResources::new(limits, DiskManagerBuilder::default());
        let export = resources.export(
            &unit,
            stream(vec![input]),
            match &packed {
                Some(packed) => LogicalExportDestination::Packed {
                    writer: packed.clone(),
                    written: Arc::default(),
                },
                None => LogicalExportDestination::Object(store.clone()),
            },
            LogicalTableExportLimits::default(),
            &cancellation,
        );
        tokio::pin!(export);
        tokio::select! {
            result = &mut export => panic!("export completed before the file open: {result:?}"),
            _ = started.notified() => {},
        }
        cancellation.cancel();
        // The export owns its file until the paused storage operation has ended.
        let paused = std::time::Duration::from_millis(100);
        assert!(tokio::time::timeout(paused, &mut export).await.is_err());
        assert!(resources.memory.in_use().2 > 0);
        release.notify_one();
        let result = export.await;
        assert!(matches!(
            result,
            Err(error::Error::LogicalTableExportCancelled { .. })
        ));
        if let Some(packed) = &packed {
            packed.abort().await.unwrap();
            assert!(!store.exists("pack-000000.bin").await.unwrap());
            assert!(!store.exists("pack-index.json").await.unwrap());
        }
        assert_eq!(
            store.exists("cpu.v1.parquet").await.unwrap(),
            !large && packed.is_none()
        );
        if !large && packed.is_none() {
            let (_, batches) = read(&store, "cpu.v1.parquet").await;
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        }
        resources.assert_idle();
    }
}

struct FailedAbortWriter(object_store::layers::mock::oio::Writer);

#[tokio::test]
async fn metric_fallback_and_ordinary_preserve_ambiguous_commits() {
    use object_store::layers::CapabilityOverrideLayer;
    use object_store::layers::mock::{Metadata, MockLayerBuilder, MockWriterFactory, oio};

    use crate::statement::copy_table_to::stream_to_managed_parquet;

    struct AmbiguousCommit(oio::Writer);
    impl oio::Write for AmbiguousCommit {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            self.0.write(bytes).await
        }
        async fn close(&mut self) -> object_store::Result<Metadata> {
            self.0.close().await?;
            Err(object_store::Error::new(
                object_store::ErrorKind::Unexpected,
                "lost close reply",
            ))
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            Err(object_store::Error::new(
                object_store::ErrorKind::Unsupported,
                "cannot abort",
            ))
        }
    }
    let factory: MockWriterFactory = Arc::new(|_, args, inner| {
        assert!(!args.if_not_exists());
        Box::new(AmbiguousCommit(inner))
    });
    let store = ObjectStore::new(object_store::services::Memory::default())
        .unwrap()
        .layer(CapabilityOverrideLayer::new(|capability| {
            capability.with_write_with_if_not_exists(false)
        }))
        .layer(
            MockLayerBuilder::default()
                .writer_factory(factory)
                .build()
                .unwrap(),
        );
    assert!(!store.info().capability().write_with_if_not_exists());
    let rows = || stream(vec![batch(vec![Some(1025)], vec![Some("a")])]);
    let mut unit = unit();
    Arc::get_mut(&mut unit.logical_tables)
        .unwrap()
        .retain(|id, _| *id == 1025);
    assert!(
        export_stream(
            &unit,
            rows(),
            &store,
            export_limits(),
            &CancellationToken::new()
        )
        .await
        .is_err()
    );
    let budget = ExportWriteBudget::new(1);
    assert!(
        stream_to_managed_parquet(
            rows(),
            store.clone(),
            "ordinary.parquet",
            &budget,
            &CancellationToken::new()
        )
        .await
        .is_err()
    );
    for path in ["cpu.v1.parquet", "ordinary.parquet"] {
        let (_, batches) = read(&store, path).await;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }
    assert_eq!(budget.available(), (1, 64 * 1024 * 1024));
}

impl object_store::layers::mock::oio::Write for FailedAbortWriter {
    async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
        self.0.write(bytes).await
    }
    async fn close(&mut self) -> object_store::Result<object_store::layers::mock::Metadata> {
        self.0.close().await
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        Err(object_store::Error::new(
            object_store::ErrorKind::PermissionDenied,
            "injected abort failure",
        ))
    }
}

#[tokio::test]
async fn cleanup_failure_preserves_resource_error() {
    use object_store::layers::mock::{MockLayerBuilder, MockWriterFactory};
    let factory: MockWriterFactory = Arc::new(|_, _, inner| Box::new(FailedAbortWriter(inner)));
    let store = ObjectStore::new(object_store::services::Memory::default())
        .unwrap()
        .layer(
            MockLayerBuilder::default()
                .writer_factory(factory)
                .build()
                .unwrap(),
        );
    let mut limits = export_limits();
    limits.writer.max_row_groups = 1;
    let result = export_stream(
        &unit(),
        stream(vec![batch(vec![Some(1025); 2], vec![Some("a"); 2])]),
        &store,
        limits,
        &CancellationToken::new(),
    )
    .await;
    assert!(matches!(
        result,
        Err(error::Error::LogicalTableExportResource { .. })
    ));
}

#[tokio::test]
async fn validates_membership_by_table_route() {
    use common_meta::kv_backend::TxnService;
    use common_meta::kv_backend::memory::MemoryKvBackend;

    let unit = unit();
    for later_physical_id in [None, Some(2048), Some(1024)] {
        let kv = Arc::new(MemoryKvBackend::default());
        let manager = TableRouteManager::new(kv.clone());
        for (&table_id, physical_id) in
            unit.logical_tables
                .keys()
                .zip([Some(1024), later_physical_id, Some(1024)])
        {
            if let Some(physical_id) = physical_id {
                let (txn, _) = manager
                    .table_route_storage()
                    .build_create_txn(table_id, &TableRouteValue::logical(physical_id))
                    .unwrap();
                assert!(kv.txn(txn).await.unwrap().succeeded);
            }
        }
        let result = unit.validate_table_routes(&manager).await;
        if later_physical_id == Some(1024) {
            result.unwrap();
        } else {
            assert!(matches!(
                result,
                Err(error::Error::InvalidLogicalTableExport { .. })
            ));
        }
    }
}

#[tokio::test]
async fn groups_and_ordinary_files_bound_open_files_and_drain() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use object_store::layers::mock::{Metadata, MockLayerBuilder, MockWriterFactory, oio};
    use tokio::sync::Semaphore;

    use crate::statement::copy_table_to::stream_to_managed_parquet;

    struct CountedWriter {
        inner: oio::Writer,
        active: Arc<AtomicUsize>,
        started: Arc<Semaphore>,
        release: Arc<Semaphore>,
    }
    impl Drop for CountedWriter {
        fn drop(&mut self) {
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
    }
    impl oio::Write for CountedWriter {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            self.inner.write(bytes).await
        }
        async fn close(&mut self) -> object_store::Result<Metadata> {
            self.started.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            self.inner.close().await
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            self.inner.abort().await
        }
    }
    for encode_workers in [1, 4] {
        for cancel in [false, true] {
            let active = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let started = Arc::new(Semaphore::new(0));
            let release = Arc::new(Semaphore::new(0));
            let factory: MockWriterFactory = Arc::new({
                let (active, peak, started, release) = (
                    active.clone(),
                    peak.clone(),
                    started.clone(),
                    release.clone(),
                );
                move |_, args, inner| {
                    assert_eq!(args.concurrent(), 1);
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    Box::new(CountedWriter {
                        inner,
                        active: active.clone(),
                        started: started.clone(),
                        release: release.clone(),
                    })
                }
            });
            let store = ObjectStore::new(object_store::services::Memory::default())
                .unwrap()
                .layer(
                    MockLayerBuilder::default()
                        .writer_factory(factory)
                        .build()
                        .unwrap(),
                );
            let limits = ExportMemoryLimits {
                batch_bytes: 1024 * 1024,
                encode_bytes: 1024 * 1024,
                encode_workers,
                ..AMPLE
            };
            let resources = TestResources::new(limits, DiskManagerBuilder::default());
            let token = CancellationToken::new();
            let mut a = unit();
            let mut b = unit();
            for (group, unit) in [("a", &mut a), ("b", &mut b)] {
                for table in Arc::get_mut(&mut unit.logical_tables).unwrap().values_mut() {
                    table.output.path = format!("{group}/{}", table.output.path);
                }
            }
            let rows = || {
                stream(vec![batch(
                    vec![Some(1025), Some(1027)],
                    vec![Some("a"), Some("b")],
                )])
            };
            let export = |unit| {
                resources.export(
                    unit,
                    rows(),
                    LogicalExportDestination::Object(store.clone()),
                    export_limits(),
                    &token,
                )
            };
            let budget = ExportWriteBudget::new(1);
            let ordinary = async {
                let _permit = budget.writer(&token).await?;
                stream_to_managed_parquet(
                    rows(),
                    store.clone(),
                    "ordinary.parquet",
                    &budget,
                    &token,
                )
                .await
            };
            let work = async { tokio::join!(export(&a), export(&b), ordinary) };
            tokio::pin!(work);
            tokio::select! {
                _ = started.acquire_many(3) => {},
                result = &mut work => panic!("completed while close paused: {result:?}"),
            }
            if cancel {
                token.cancel();
            }
            let paused = std::time::Duration::from_millis(50);
            assert!(tokio::time::timeout(paused, &mut work).await.is_err());
            release.add_permits(7);
            let (a, b, ordinary) = work.await;
            assert_eq!(a.is_err(), cancel);
            assert_eq!(b.is_err(), cancel);
            assert_eq!(ordinary.is_err(), cancel);
            assert_eq!(active.load(Ordering::SeqCst), 0);
            // A full buffer of each of the two tables with rows may stream to a file.
            assert!(peak.load(Ordering::SeqCst) <= 2 * (encode_workers + 2) + 1);
            resources.assert_idle();
            assert_eq!(budget.available(), (1, 64 * 1024 * 1024));
        }
    }
}

#[test]
fn nested_dictionary_conversion_limits_child_ranges_and_charges_null_parents() {
    let values = Arc::new(DictionaryArray::<UInt32Type>::new(
        UInt32Array::from(vec![0; 1024]),
        Arc::new(StringArray::from(vec!["x".repeat(4096)])),
    )) as ArrayRef;
    let list = ListArray::new(
        Arc::new(Field::new("item", values.data_type().clone(), true)),
        OffsetBuffer::new(vec![0i32, 1023, 1024].into()),
        values,
        None,
    );
    let input = RecordBatch::try_from_iter([("list", Arc::new(list) as ArrayRef)]).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "list",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    )]));
    let output = convert_rows(&input.slice(1, 1), &schema).unwrap();
    assert!(output.get_array_memory_size() < 16384);
    let list = output.column(0).as_list::<i32>();
    assert_eq!(list.value_offsets(), &[0, 1]);
    assert_eq!(list.values().as_string::<i32>().value(0), "x".repeat(4096));

    let values = Arc::new(DictionaryArray::<UInt32Type>::new(
        UInt32Array::from(vec![0]),
        Arc::new(StringArray::from(vec!["x".repeat(4096)])),
    )) as ArrayRef;
    let structure = StructArray::new(
        vec![Arc::new(Field::new(
            "child",
            values.data_type().clone(),
            true,
        ))]
        .into(),
        vec![values],
        Some(arrow::buffer::NullBuffer::from(vec![false])),
    );
    let input = RecordBatch::try_from_iter([("struct", Arc::new(structure) as ArrayRef)]).unwrap();
    assert!(rows_within_budget(&input, 0, 1, 128, &[]).is_err());
}
