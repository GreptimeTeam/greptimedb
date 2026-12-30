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

use std::assert_matches;
use std::time::Duration;

use common_meta::ddl::alter_table::AlterTableProcedure;
use common_procedure::Error as ProcedureError;
use tests_integration::cluster::GreptimeDbClusterBuilder;
use tests_integration::test_util::{execute_sql, try_execute_sql};

#[tokio::test(flavor = "multi_thread")]
async fn test_alter_poison_after_partial_success() {
    let builder = GreptimeDbClusterBuilder::new("alter_poison")
        .await
        .with_datanodes(2);
    let mut cluster = builder.build(false).await;
    let fe = cluster.fe_instance().clone();
    execute_sql(
        &fe,
        "CREATE TABLE base (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY)
         PARTITION ON COLUMNS (host) (host < 'm', host >= 'm') ENGINE=mito",
    )
    .await;
    execute_sql(&fe, "ALTER TABLE base ADD COLUMN az STRING PRIMARY KEY").await;

    // Let one region apply the ALTER, then make every retry fail on both datanodes.
    let mut second = builder.disconnect_datanode(&mut cluster, 2).await;
    let disconnect_first = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !cluster
                .list_all_regions()
                .await
                .values()
                .any(|r| r.metadata().column_by_name("dc").is_some())
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the first datanode should add dc");
        builder.disconnect_datanode(&mut cluster, 1).await
    };
    let (result, mut first) = tokio::join!(
        try_execute_sql(&fe, "ALTER TABLE base ADD COLUMN dc STRING PRIMARY KEY"),
        disconnect_first
    );
    result.unwrap_err();
    let procedures = cluster
        .metasrv
        .procedure_manager()
        .list_procedures()
        .await
        .unwrap();
    let failed = procedures
        .iter()
        .find(|p| p.type_name == AlterTableProcedure::TYPE_NAME && p.state.is_failed())
        .expect("ALTER should fail after exhausting retries");
    assert_matches!(
        failed.state.error().unwrap().as_ref(),
        ProcedureError::RetryTimesExceeded { .. }
    );

    first.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
    drop((first, second));
    for id in [1, 2] {
        builder.start_datanode(&mut cluster, id).await;
    }

    // The catalog still has next_column_id = 4. Neither region can reuse it for rack.
    let err = try_execute_sql(&fe, "ALTER TABLE base ADD COLUMN rack STRING PRIMARY KEY")
        .await
        .unwrap_err();
    let mut mappings = cluster
        .list_all_regions()
        .await
        .values()
        .filter_map(|region| {
            let meta = region.metadata();
            meta.column_by_name("az")?;
            Some(["dc", "rack"].map(|name| meta.column_by_name(name).map(|c| c.column_id)))
        })
        .collect::<Vec<_>>();
    mappings.sort_unstable();
    assert_eq!(mappings, [[None, None], [Some(4), None]]);
    assert!(
        common_error::root_source(&err)
            .unwrap_or(&err)
            .to_string()
            .contains("poison"),
        "{err:?}"
    );
}
