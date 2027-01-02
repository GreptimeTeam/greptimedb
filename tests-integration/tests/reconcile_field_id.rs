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

use std::sync::Arc;

use api::v1::value::ValueData;
use api::v1::{ColumnDataType, ColumnSchema as PbColumnSchema, Row, Rows, SemanticType, Value};
use common_meta::DatanodeId;
use common_meta::reconciliation::ResolveStrategy;
use common_procedure::watcher;
use common_recordbatch::RecordBatches;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, Schema};
use mito2::engine::MitoEngine;
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::RegionEngine;
use store_api::region_request::{
    AddColumn, AlterKind, RegionAlterRequest, RegionCompactRequest, RegionFlushRequest,
    RegionPutRequest, RegionRequest,
};
use store_api::storage::{ColumnId, RegionId, ScanRequest, TableId};
use table::table_reference::TableReference;
use tests_integration::cluster::{GreptimeDbCluster, GreptimeDbClusterBuilder};
use tests_integration::test_util::{execute_sql, get_table_id};

fn mito(cluster: &GreptimeDbCluster, node: DatanodeId) -> MitoEngine {
    cluster.datanode_instances[&node]
        .region_server()
        .mito_engine()
        .unwrap()
}

async fn add_field(engine: &MitoEngine, region_id: RegionId, name: &str, id: ColumnId) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_id: id,
                            column_schema: ColumnSchema::new(
                                name,
                                ConcreteDataType::string_datatype(),
                                true,
                            ),
                            semantic_type: SemanticType::Field,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await
        .unwrap();
}

async fn drop_field(engine: &MitoEngine, region_id: RegionId, name: &str) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::DropColumns {
                    names: vec![name.to_string()],
                },
            }),
        )
        .await
        .unwrap();
}

async fn put_and_flush(
    engine: &MitoEngine,
    region_id: RegionId,
    host: &str,
    ts_ms: i64,
    val: f64,
    field_name: &str,
    field_val: &str,
) {
    let schema = vec![
        PbColumnSchema {
            column_name: "ts".to_string(),
            datatype: ColumnDataType::TimestampMillisecond as i32,
            semantic_type: SemanticType::Timestamp as i32,
            ..Default::default()
        },
        PbColumnSchema {
            column_name: "host".to_string(),
            datatype: ColumnDataType::String as i32,
            semantic_type: SemanticType::Tag as i32,
            ..Default::default()
        },
        PbColumnSchema {
            column_name: "val".to_string(),
            datatype: ColumnDataType::Float64 as i32,
            semantic_type: SemanticType::Field as i32,
            ..Default::default()
        },
        PbColumnSchema {
            column_name: field_name.to_string(),
            datatype: ColumnDataType::String as i32,
            semantic_type: SemanticType::Field as i32,
            ..Default::default()
        },
    ];
    let rows = Rows {
        schema,
        rows: vec![Row {
            values: vec![
                Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(ts_ms)),
                },
                Value {
                    value_data: Some(ValueData::StringValue(host.to_string())),
                },
                Value {
                    value_data: Some(ValueData::F64Value(val)),
                },
                Value {
                    value_data: Some(ValueData::StringValue(field_val.to_string())),
                },
            ],
        }],
    };
    engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                rows,
                hint: None,
                skip_wal: false,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest {
                row_group_size: None,
                reason: None,
            }),
        )
        .await
        .unwrap();
}

async fn scan_pretty(engine: &MitoEngine, region_id: RegionId) -> String {
    RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap()
    .pretty_print()
    .unwrap()
}

async fn table_regions(
    cluster: &GreptimeDbCluster,
    table_id: TableId,
) -> Vec<(DatanodeId, RegionId)> {
    let (_, route) = cluster
        .metasrv
        .table_metadata_manager()
        .table_route_manager()
        .get_physical_table_route(table_id)
        .await
        .unwrap();
    let mut regions: Vec<_> = route
        .region_routes
        .into_iter()
        .map(|r| (r.leader_peer.unwrap().id, r.region.id))
        .collect();
    regions.sort_by_key(|(_, r)| r.region_number());
    assert_eq!(regions.len(), 2);
    assert_ne!(regions[0].0, regions[1].0);
    regions
}

async fn run_reconcile(
    cluster: &GreptimeDbCluster,
    table_name: &str,
    strategy: ResolveStrategy,
) -> Result<(), String> {
    let table_ref = TableReference::full("greptime", "public", table_name);
    let pid = cluster
        .metasrv
        .reconciliation_manager()
        .reconcile_table(table_ref, strategy)
        .await
        .unwrap();
    watcher::wait(
        &mut cluster
            .metasrv
            .procedure_manager()
            .procedure_watcher(pid)
            .unwrap(),
    )
    .await
    .map(|_| ())
    .map_err(|e| format!("{e:?}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_reconcile_rejects_field_id_rebind_and_preserves_state() {
    let builder = GreptimeDbClusterBuilder::new("reconcile_field_id_rebind")
        .await
        .with_datanodes(2);
    let mut cluster = builder.build(false).await;
    let fe = cluster.fe_instance().clone();

    // --- 1. UseLatest conflict ---
    execute_sql(
        &fe,
        "CREATE TABLE rebind_latest (
            ts TIMESTAMP TIME INDEX,
            host STRING PRIMARY KEY,
            val DOUBLE
        ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm') ENGINE=mito",
    )
    .await;
    let id_latest = get_table_id(&cluster.metasrv, "rebind_latest").await;
    let r_latest = table_regions(&cluster, id_latest).await;
    let (dn0, r0) = r_latest[0];
    let (dn1, r1) = r_latest[1];

    add_field(&mito(&cluster, dn0), r0, "col_a", 3).await;
    put_and_flush(&mito(&cluster, dn0), r0, "a", 1000, 1.0, "col_a", "val_r0").await;

    add_field(&mito(&cluster, dn1), r1, "col_b", 3).await;
    put_and_flush(&mito(&cluster, dn1), r1, "z", 2000, 2.0, "col_b", "val_r1").await;
    add_field(&mito(&cluster, dn1), r1, "tmp_bump", 4).await;
    drop_field(&mito(&cluster, dn1), r1, "tmp_bump").await;

    // Compact before rejected reconciliation.
    for (dn, r) in &r_latest {
        mito(&cluster, *dn)
            .handle_request(*r, RegionRequest::Compact(RegionCompactRequest::default()))
            .await
            .unwrap();
    }

    let r0_meta_before = mito(&cluster, dn0).get_metadata(r0).await.unwrap();
    let r1_meta_before = mito(&cluster, dn1).get_metadata(r1).await.unwrap();
    let r0_scan_before = scan_pretty(&mito(&cluster, dn0), r0).await;
    let r1_scan_before = scan_pretty(&mito(&cluster, dn1), r1).await;

    let err = run_reconcile(&cluster, "rebind_latest", ResolveStrategy::UseLatest)
        .await
        .unwrap_err();
    let msg = format!("{err:?}");
    assert!(msg.contains('3'), "{msg}");
    assert!(msg.contains("col_a"), "{msg}");
    assert!(msg.contains("col_b"), "{msg}");

    assert_eq!(
        mito(&cluster, dn0).get_metadata(r0).await.unwrap(),
        r0_meta_before
    );
    assert_eq!(
        mito(&cluster, dn1).get_metadata(r1).await.unwrap(),
        r1_meta_before
    );

    // --- 2. UseMetasrv conflict ---
    execute_sql(
        &fe,
        "CREATE TABLE rebind_metasrv (
            ts TIMESTAMP TIME INDEX,
            host STRING PRIMARY KEY,
            val DOUBLE
        ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm') ENGINE=mito",
    )
    .await;
    let id_ms = get_table_id(&cluster.metasrv, "rebind_metasrv").await;
    let r_ms = table_regions(&cluster, id_ms).await;
    let (msdn0, msr0) = r_ms[0];
    let (msdn1, msr1) = r_ms[1];

    add_field(&mito(&cluster, msdn0), msr0, "col_a", 3).await;
    put_and_flush(
        &mito(&cluster, msdn0),
        msr0,
        "a",
        1000,
        1.0,
        "col_a",
        "ms_val_r0",
    )
    .await;
    add_field(&mito(&cluster, msdn1), msr1, "col_b", 3).await;
    put_and_flush(
        &mito(&cluster, msdn1),
        msr1,
        "z",
        2000,
        2.0,
        "col_b",
        "ms_val_r1",
    )
    .await;

    let manager = cluster.metasrv.table_metadata_manager();
    let current = manager
        .table_info_manager()
        .get(id_ms)
        .await
        .unwrap()
        .unwrap();
    let mut new_info = current.table_info.clone();
    let mut cols = new_info.meta.schema.column_schemas().to_vec();
    cols.push(ColumnSchema::new(
        "col_b",
        ConcreteDataType::string_datatype(),
        true,
    ));
    new_info.meta.schema = Arc::new(Schema::new_with_version(
        cols,
        new_info.meta.schema.version() + 1,
    ));
    new_info.meta.column_ids = vec![0, 1, 2, 3];
    new_info.meta.value_indices.push(3);
    new_info.meta.next_column_id = 4;
    new_info.ident.version += 1;
    manager
        .update_table_info(&current, None, new_info)
        .await
        .unwrap();

    let ms0_meta_before = mito(&cluster, msdn0).get_metadata(msr0).await.unwrap();
    let ms1_meta_before = mito(&cluster, msdn1).get_metadata(msr1).await.unwrap();
    let ms0_scan_before = scan_pretty(&mito(&cluster, msdn0), msr0).await;
    let ms1_scan_before = scan_pretty(&mito(&cluster, msdn1), msr1).await;

    let err = run_reconcile(&cluster, "rebind_metasrv", ResolveStrategy::UseMetasrv)
        .await
        .unwrap_err();
    let msg = format!("{err:?}");
    assert!(msg.contains('3'), "{msg}");
    assert!(msg.contains("col_a"), "{msg}");
    assert!(msg.contains("col_b"), "{msg}");

    assert_eq!(
        mito(&cluster, msdn0).get_metadata(msr0).await.unwrap(),
        ms0_meta_before
    );
    assert_eq!(
        mito(&cluster, msdn1).get_metadata(msr1).await.unwrap(),
        ms1_meta_before
    );

    // --- 3. Valid UseLatest evolution control (fresh Field ID 3) ---
    execute_sql(
        &fe,
        "CREATE TABLE rebind_valid (
            ts TIMESTAMP TIME INDEX,
            host STRING PRIMARY KEY,
            val DOUBLE
        ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm') ENGINE=mito",
    )
    .await;
    let id_valid = get_table_id(&cluster.metasrv, "rebind_valid").await;
    let r_valid = table_regions(&cluster, id_valid).await;
    let (_vdn0, _vr0) = r_valid[0];
    let (vdn1, vr1) = r_valid[1];
    add_field(&mito(&cluster, vdn1), vr1, "col_extra", 3).await;
    put_and_flush(
        &mito(&cluster, vdn1),
        vr1,
        "z",
        2000,
        2.0,
        "col_extra",
        "valid_val",
    )
    .await;
    run_reconcile(&cluster, "rebind_valid", ResolveStrategy::UseLatest)
        .await
        .unwrap();
    let valid_sql = execute_sql(
        &fe,
        "SELECT host, col_extra FROM rebind_valid ORDER BY host",
    )
    .await
    .data
    .pretty_print()
    .await;
    assert!(valid_sql.contains("valid_val"), "{valid_sql}");

    // --- 4. Compact after rejected reconciliation & restart both datanodes ---
    for (dn, r) in r_latest.iter().chain(r_ms.iter()) {
        mito(&cluster, *dn)
            .handle_request(*r, RegionRequest::Compact(RegionCompactRequest::default()))
            .await
            .unwrap();
    }
    let mut d1 = builder.disconnect_datanode(&mut cluster, 1).await;
    let mut d2 = builder.disconnect_datanode(&mut cluster, 2).await;
    d1.shutdown().await.unwrap();
    d2.shutdown().await.unwrap();
    drop((d1, d2));
    builder.start_datanode(&mut cluster, 1).await;
    builder.start_datanode(&mut cluster, 2).await;

    assert_eq!(
        mito(&cluster, dn0).get_metadata(r0).await.unwrap(),
        r0_meta_before
    );
    assert_eq!(
        mito(&cluster, dn1).get_metadata(r1).await.unwrap(),
        r1_meta_before
    );
    assert_eq!(scan_pretty(&mito(&cluster, dn0), r0).await, r0_scan_before);
    assert_eq!(scan_pretty(&mito(&cluster, dn1), r1).await, r1_scan_before);

    assert_eq!(
        mito(&cluster, msdn0).get_metadata(msr0).await.unwrap(),
        ms0_meta_before
    );
    assert_eq!(
        mito(&cluster, msdn1).get_metadata(msr1).await.unwrap(),
        ms1_meta_before
    );
    assert_eq!(
        scan_pretty(&mito(&cluster, msdn0), msr0).await,
        ms0_scan_before
    );
    assert_eq!(
        scan_pretty(&mito(&cluster, msdn1), msr1).await,
        ms1_scan_before
    );
}
