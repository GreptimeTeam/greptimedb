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

//! End-to-end tests for `COPY ... FROM STDIN` over the PostgreSQL protocol,
//! covering the full ingestion path (parser -> insert -> storage).

use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_telemetry::init_default_ut_logging;
use datatypes::arrow;
use frontend::service_config::PostgresOptions;
use futures::SinkExt;
use tokio_postgres::NoTls;
use tokio_postgres::error::SqlState;

use crate::test_util::{StorageType, setup_pg_server, setup_pg_server_with_postgres_options};

async fn connect(port: u16) -> tokio_postgres::Client {
    let url = format!("host=127.0.0.1 port={port} dbname=public connect_timeout=5");
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    let _handle = tokio::spawn(conn);
    client
}

async fn feed_copy_in(
    client: &tokio_postgres::Client,
    sql: &str,
    chunks: Vec<Bytes>,
) -> std::result::Result<u64, tokio_postgres::Error> {
    let mut sink = Box::pin(client.copy_in(sql).await?);
    for chunk in chunks {
        sink.as_mut().send(chunk).await?;
    }
    sink.as_mut().finish().await
}

/// Standard IPC output, not Flight protobuf messages or PostgreSQL binary COPY.
fn arrow_copy_payload(compression: Option<arrow::ipc::CompressionType>, batches: usize) -> Vec<u8> {
    use arrow::array::{ArrayRef, Float64Array, StringArray, TimestampMillisecondArray};
    use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    // Field order deliberately differs from the table's declaration.
    let batch = RecordBatch::try_from_iter(vec![
        (
            "val",
            Arc::new(Float64Array::from(vec![Some(1.5), None])) as ArrayRef,
        ),
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![1000, 2000])) as ArrayRef,
        ),
        (
            "host",
            Arc::new(StringArray::from(vec!["a", "z"])) as ArrayRef,
        ),
    ])
    .unwrap();
    let options = IpcWriteOptions::default()
        .try_with_compression(compression)
        .unwrap();
    let mut writer =
        StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
    for _ in 0..batches {
        writer.write(&batch).unwrap();
    }
    writer.finish().unwrap();
    writer.into_inner().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_arrow_end_to_end() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_arrow").await;
    let client = connect(server.bind_addr().unwrap().port()).await;
    client.simple_query("CREATE TABLE arrow_copy (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX)").await.unwrap();
    for compression in [
        None,
        Some(arrow::ipc::CompressionType::LZ4_FRAME),
        Some(arrow::ipc::CompressionType::ZSTD),
    ] {
        let payload = arrow_copy_payload(compression, 3);
        let rows = feed_copy_in(
            &client,
            "COPY public.arrow_copy FROM STDIN WITH (FORMAT arrow)",
            payload.chunks(7).map(Bytes::copy_from_slice).collect(),
        )
        .await
        .unwrap();
        assert_eq!(rows, 6);
        let messages = client
            .simple_query(
                "SELECT host, val, CAST(ts AS BIGINT) AS millis FROM arrow_copy ORDER BY ts",
            )
            .await
            .unwrap();
        let rows: Vec<_> = messages
            .iter()
            .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(host_of(rows[0], 0), "a");
        assert_eq!(host_of(rows[0], 1), "1.5");
        assert_eq!(host_of(rows[0], 2), "1000");
        assert_eq!(host_of(rows[1], 0), "z");
        assert_eq!(host_of(rows[1], 1), "");
    }
    assert_eq!(
        feed_copy_in(
            &client,
            "COPY arrow_copy FROM STDIN WITH (FORMAT arrow)",
            vec![Bytes::from(arrow_copy_payload(None, 0))]
        )
        .await
        .unwrap(),
        0
    );
    server.shutdown().await.unwrap();
}

/// A forged IPC length must be rejected before Arrow's LZ4 decoder can grow
/// an output Vec beyond that length. Exercise the actual COPY endpoint, not
/// just the reservation estimator, and verify failure leaves the session usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_arrow_understated_lz4_length() {
    use arrow::array::{ArrayRef, Float64Array, StringArray, TimestampMillisecondArray};
    use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
    use arrow::record_batch::RecordBatch;
    use bytes::Buf;
    use std::sync::Arc;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_arrow_lz4_bound").await;
    let client = connect(server.bind_addr().unwrap().port()).await;
    client
        .simple_query(
            "CREATE TABLE arrow_lz4 (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX)",
        )
        .await
        .unwrap();
    let batch = RecordBatch::try_from_iter(vec![
        (
            "host",
            Arc::new(StringArray::from(vec!["x".repeat(8 * 1024 * 1024)])) as ArrayRef,
        ),
        ("val", Arc::new(Float64Array::from(vec![1.5])) as ArrayRef),
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![1000])) as ArrayRef,
        ),
    ])
    .unwrap();
    let options = IpcWriteOptions::default()
        .try_with_compression(Some(arrow::ipc::CompressionType::LZ4_FRAME))
        .unwrap();
    let mut writer =
        StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    let mut payload = writer.into_inner().unwrap();
    assert!(payload.len() < 64 * 1024);
    // StreamWriter emits modern IPC framing: continuation + metadata length.
    let mut offset = 0;
    let mut forged = false;
    while offset < payload.len() {
        let mut prefix = &payload[offset..];
        assert_eq!(prefix.get_i32_le(), -1);
        let length = prefix.get_i32_le() as usize;
        if length == 0 {
            break;
        }
        let body_start = offset + 8 + length;
        let message = arrow::ipc::root_as_message(&payload[offset + 8..body_start]).unwrap();
        let next = body_start + message.bodyLength() as usize;
        if let Some(batch) = message.header_as_record_batch() {
            for buffer in batch.buffers().unwrap() {
                if buffer.length() < 8 {
                    continue;
                }
                let start = body_start + buffer.offset() as usize;
                if (&payload[start..start + 8]).get_i64_le() >= 8 * 1024 * 1024 {
                    payload[start..start + 8].copy_from_slice(&1i64.to_le_bytes());
                    forged = true;
                    break;
                }
            }
        }
        if forged {
            break;
        }
        offset = next;
    }
    assert!(forged);
    let error = feed_copy_in(
        &client,
        "COPY arrow_lz4 FROM STDIN WITH (FORMAT arrow)",
        payload.chunks(1024).map(Bytes::copy_from_slice).collect(),
    )
    .await
    .unwrap_err();
    let error = error.as_db_error().unwrap();
    assert_eq!(error.code().code(), "22P04");
    assert!(
        error
            .message()
            .contains("LZ4 output exceeds its declared length"),
        "{error}"
    );
    let messages = client
        .simple_query("SELECT count(*) FROM arrow_lz4")
        .await
        .unwrap();
    let count = messages.iter().find_map(|message| match message {
        tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
        _ => None,
    });
    assert_eq!(count, Some("0"));
    assert_eq!(
        feed_copy_in(
            &client,
            "COPY arrow_lz4 FROM STDIN WITH (FORMAT arrow)",
            vec![Bytes::from(arrow_copy_payload(
                Some(arrow::ipc::CompressionType::LZ4_FRAME),
                1
            ))]
        )
        .await
        .unwrap(),
        2
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_arrow_partitioned() {
    init_default_ut_logging();
    let instance = crate::tests::create_distributed_instance("pg_copy_arrow_partitioned").await;
    let server =
        crate::test_util::setup_pg_server_for_frontend_instance(instance.frontend(), None).await;
    let client = connect(server.bind_addr().unwrap().port()).await;
    client.simple_query(
        "CREATE TABLE arrow_partitioned (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')"
    ).await.unwrap();
    assert_eq!(
        feed_copy_in(
            &client,
            "COPY arrow_partitioned FROM STDIN WITH (FORMAT arrow)",
            vec![Bytes::from(arrow_copy_payload(
                Some(arrow::ipc::CompressionType::ZSTD),
                1
            ))]
        )
        .await
        .unwrap(),
        2
    );
    let messages = client
        .simple_query("SELECT host FROM arrow_partitioned ORDER BY host")
        .await
        .unwrap();
    let hosts: Vec<_> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        })
        .collect();
    assert_eq!(hosts, vec!["a", "z"]);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_arrow_skip_wal() {
    use crate::test_util::{
        MockInstanceImpl, assert_wal_delta, setup_pg_server_for_frontend_instance,
    };

    init_default_ut_logging();
    for (distributed, partitioned) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut db =
            MockInstanceImpl::new(&format!("pg_copy_arrow_wal_{partitioned}"), distributed).await;
        let server = setup_pg_server_for_frontend_instance(db.frontend(), None).await;
        let client = connect(server.bind_addr().unwrap().port()).await;
        let partition = if partitioned {
            " PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')"
        } else {
            ""
        };
        client.simple_query(&format!(
            "CREATE TABLE arrow_wal (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX){partition}"
        )).await.unwrap();
        let mut before = db.flush_and_snapshot_wal().await;
        assert_eq!(before.len(), if partitioned { 2 } else { 1 });
        for hint in [None, Some(true), Some(false), None] {
            let option = hint
                .map(|value| format!(", insert_skip_wal {value}"))
                .unwrap_or_default();
            assert_eq!(
                feed_copy_in(
                    &client,
                    &format!("COPY arrow_wal FROM STDIN WITH (FORMAT arrow{option})"),
                    vec![Bytes::from(arrow_copy_payload(None, 2))]
                )
                .await
                .unwrap(),
                4
            );
            let after = db.flush_and_snapshot_wal().await;
            assert_wal_delta(&before, &after, hint == Some(true));
            for (id, &(flushed_sequence, _)) in &after {
                assert!(
                    flushed_sequence > before[id].0,
                    "region {id:?} received no rows"
                );
            }
            before = after;
        }
        server.shutdown().await.unwrap();
        db.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_arrow_schema_evolution() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_arrow_schema").await;
    let client = connect(server.bind_addr().unwrap().port()).await;
    client
        .simple_query(
            "CREATE TABLE arrow_schema (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX)",
        )
        .await
        .unwrap();
    let payload = arrow_copy_payload(None, 1);
    let error = feed_copy_in(
        &client,
        "COPY arrow_schema FROM STDIN WITH (FORMAT arrow, auto_create_table false)",
        vec![Bytes::from(payload.clone())],
    )
    .await
    .unwrap_err();
    assert!(error.as_db_error().is_some());
    // Request-local hints must not disable schema evolution on the next COPY.
    assert_eq!(feed_copy_in(&client,
        "COPY arrow_schema FROM STDIN WITH (FORMAT arrow, auto_create_table true, insert_skip_wal false)",
        vec![Bytes::from(payload)]).await.unwrap(), 2);
    let messages = client
        .simple_query("SELECT val FROM arrow_schema ORDER BY ts")
        .await
        .unwrap();
    let row = messages
        .iter()
        .find(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
        .unwrap();
    assert_eq!(host_of(row, 0), "1.5");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_arrow_errors_and_recovery() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_arrow_errors").await;
    let client = connect(server.bind_addr().unwrap().port()).await;
    client.simple_query("CREATE TABLE arrow_errors (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX)").await.unwrap();
    for sql in [
        "COPY FROM STDIN WITH (FORMAT arrow)",
        "COPY arrow_errors (host, ts) FROM STDIN WITH (FORMAT arrow)",
        "COPY missing_table FROM STDIN WITH (FORMAT arrow)",
        "COPY arrow_errors FROM STDIN WITH (FORMAT arrow, pipeline_name 'p')",
    ] {
        let error = client.simple_query(sql).await.unwrap_err();
        assert!(error.as_db_error().is_some(), "{sql}: {error}");
    }
    let payload = arrow_copy_payload(None, 1);
    for bytes in [
        Vec::new(),
        b"not arrow".to_vec(),
        payload[..payload.len() - 10].to_vec(),
    ] {
        assert!(
            feed_copy_in(
                &client,
                "COPY arrow_errors FROM STDIN WITH (FORMAT arrow)",
                vec![Bytes::from(bytes)]
            )
            .await
            .is_err()
        );
        assert!(!client.simple_query("SELECT 1").await.unwrap().is_empty());
    }
    // Earlier complete batches are not rolled back when a later frame is bad.
    let mut bad_tail = payload[..payload.len() - 8].to_vec();
    bad_tail.extend_from_slice(&[255, 255, 255, 255, 1]);
    assert!(
        feed_copy_in(
            &client,
            "COPY arrow_errors FROM STDIN WITH (FORMAT arrow)",
            vec![Bytes::from(bad_tail)]
        )
        .await
        .is_err()
    );
    let messages = client
        .simple_query("SELECT count(*) FROM arrow_errors")
        .await
        .unwrap();
    let row = messages
        .iter()
        .find(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
        .unwrap();
    assert_eq!(host_of(row, 0), "2");
    assert_eq!(
        feed_copy_in(
            &client,
            "COPY arrow_errors FROM STDIN WITH (FORMAT arrow)",
            vec![Bytes::from(payload)]
        )
        .await
        .unwrap(),
        2
    );
    server.shutdown().await.unwrap();
}

fn host_of(message: &tokio_postgres::SimpleQueryMessage, column: usize) -> String {
    let tokio_postgres::SimpleQueryMessage::Row(row) = message else {
        panic!("expected row, got {message:?}");
    };
    // simple_query renders NULL as `None`, not empty string.
    row.get(column).map(str::to_string).unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_end_to_end() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_e2e").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE copy_demo (host STRING, val DOUBLE, note STRING, ts TIMESTAMP, TIME INDEX(ts))",
        )
        .await
        .unwrap();

    // CSV format with quoted field and NULL (unquoted empty) value.
    let rows = feed_copy_in(
        &client,
        "COPY copy_demo FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from_static(
            b"host1,1.5,\"hello, world\",2023-11-14 22:13:20\nhost2,,x,2023-11-14 22:13:21\n",
        )],
    )
    .await
    .unwrap();
    assert_eq!(rows, 2);

    // A column list targeting a subset.
    let rows = feed_copy_in(
        &client,
        "COPY copy_demo (note, ts) FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from_static(
            b"from_column_list,2023-11-14 22:13:24\n",
        )],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    // Verify data written through the real insert path.
    let messages = client
        .simple_query("SELECT host, val, note FROM copy_demo ORDER BY ts")
        .await
        .unwrap();
    let rows: Vec<_> = messages
        .iter()
        .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(host_of(rows[0], 0), "host1");
    assert_eq!(host_of(rows[0], 2), "hello, world");
    assert_eq!(host_of(rows[1], 0), "host2");
    // NULL val and note round-trip as NULL.
    assert_eq!(host_of(rows[2], 0), "");
    assert_eq!(host_of(rows[2], 2), "from_column_list");

    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_error_keeps_table_clean() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_error").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE copy_err (host STRING, val DOUBLE, ts TIMESTAMP, TIME INDEX(ts))",
        )
        .await
        .unwrap();

    // Bad double value aborts the copy.
    let err = match feed_copy_in(
        &client,
        "COPY copy_err FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from_static(
            b"host1,not_a_double,2023-11-14 22:13:20\n",
        )],
    )
    .await
    {
        Ok(_) => panic!("expected COPY to fail"),
        Err(e) => e,
    };
    assert!(
        err.as_db_error()
            .expect("expected db error")
            .message()
            .contains("failed to parse"),
        "{err}"
    );

    // A bare COPY (PostgreSQL's text default) fails with guidance.
    let err = match client.copy_in::<_, Bytes>("COPY copy_err FROM STDIN").await {
        Ok(_) => panic!("expected bare COPY to fail"),
        Err(e) => e,
    };
    let message = err
        .as_db_error()
        .expect("expected db error")
        .message()
        .to_string();
    assert!(message.contains("requires an explicit format"), "{message}");

    // The connection stays usable and no rows were written.
    let messages = client
        .simple_query("SELECT host FROM copy_err")
        .await
        .unwrap();
    assert!(
        messages
            .iter()
            .all(|m| !matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))),
        "expected no rows, got {messages:?}"
    );

    server.shutdown().await.unwrap();
}

/// Exercises the CSV format's options end-to-end through a Postgres
/// client driver: HEADER, custom delimiter, quoted fields with embedded
/// newlines and escaped quotes, CRLF record separators and NULL fields.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_csv_options() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_csv_options").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE copy_csv_opts (host STRING, val DOUBLE, note STRING, ts TIMESTAMP, TIME INDEX(ts))",
        )
        .await
        .unwrap();

    let rows = feed_copy_in(
        &client,
        // WITH omitted, matching PostgreSQL; HEADER skips the first record.
        "COPY copy_csv_opts FROM STDIN (FORMAT csv, HEADER, DELIMITER ';')",
        vec![Bytes::from_static(
            b"host;val;note;ts\r\n\
              h1;1.5;\"line one\nline two\";2023-11-14 22:13:20\r\n\
              h2;;\"say \"\"hi\"\"\";2023-11-14 22:13:21\r\n",
        )],
    )
    .await
    .unwrap();
    assert_eq!(rows, 2);

    // Verify the parsed values came through the real insert path.
    let messages = client
        .simple_query("SELECT host, val, note FROM copy_csv_opts ORDER BY ts")
        .await
        .unwrap();
    let rows: Vec<_> = messages
        .iter()
        .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
        .collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(host_of(rows[0], 0), "h1");
    assert_eq!(host_of(rows[0], 1), "1.5");
    // Quoted field with an embedded newline survives the round trip.
    assert_eq!(host_of(rows[0], 2), "line one\nline two");
    assert_eq!(host_of(rows[1], 0), "h2");
    // Unquoted empty field is NULL; escaped quotes decode to one quote.
    assert_eq!(host_of(rows[1], 1), "");
    assert_eq!(host_of(rows[1], 2), "say \"hi\"");

    server.shutdown().await.unwrap();
}

/// COPY OUT → COPY IN round trip: PostgreSQL's COPY OUT emits `t`/`f`
/// for booleans, which COPY IN must accept back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_bool_round_trip() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_bool_rt").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE bool_src (flag BOOLEAN, ts TIMESTAMP, TIME INDEX(ts));
             CREATE TABLE bool_dst (flag BOOLEAN, ts TIMESTAMP, TIME INDEX(ts));
             INSERT INTO bool_src VALUES (true, '2024-01-01 00:00:00'), (false, '2024-01-01 00:00:01'), (true, '2024-01-01 00:00:02');",
        )
        .await
        .unwrap();

    // COPY OUT: collect the exported bytes.
    let mut exported = Vec::new();
    let mut out = Box::pin(
        client
            .copy_out(
                "COPY (SELECT flag, ts FROM bool_src ORDER BY ts) TO STDOUT WITH (FORMAT csv)",
            )
            .await
            .unwrap(),
    );
    use futures::StreamExt;
    while let Some(chunk) = out.as_mut().next().await {
        exported.extend_from_slice(&chunk.unwrap());
    }
    // The wire encoder emits PostgreSQL boolean spellings.
    let text = String::from_utf8(exported.clone()).unwrap();
    assert!(text.contains("t,"), "COPY OUT should emit t/f, got: {text}");
    assert!(text.contains("f,"), "COPY OUT should emit t/f, got: {text}");

    // COPY IN: the exact bytes must import back.
    let rows = feed_copy_in(
        &client,
        "COPY bool_dst FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from(exported)],
    )
    .await
    .unwrap();
    assert_eq!(rows, 3);

    let messages = client
        .simple_query("SELECT flag FROM bool_dst ORDER BY ts")
        .await
        .unwrap();
    let flags: Vec<&str> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        })
        .collect();
    // The simple-query path also renders booleans in the t/f spelling.
    assert_eq!(flags, vec!["t", "f", "t"]);

    server.shutdown().await.unwrap();
}

/// A failed COPY must release its state so a later COPY on the same
/// connection works; this guards the error-path state drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_failed_copy_then_new_copy() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_fail_reuse").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE copy_reuse (host STRING, val DOUBLE, ts TIMESTAMP, TIME INDEX(ts))",
        )
        .await
        .unwrap();

    // A copy that fails at CopyDone (bad double parsed at flush time).
    let err = match feed_copy_in(
        &client,
        "COPY copy_reuse FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from_static(
            b"host1,not_a_double,2024-01-01 00:00:00\n",
        )],
    )
    .await
    {
        Ok(_) => panic!("expected COPY to fail"),
        Err(e) => e,
    };
    assert!(err.as_db_error().is_some(), "{err}");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // The connection is usable and a NEW copy succeeds on it.
    let rows = feed_copy_in(
        &client,
        "COPY copy_reuse FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from_static(b"host1,1.5,2024-01-01 00:00:01\n")],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    let messages = client
        .simple_query("SELECT host, val FROM copy_reuse")
        .await
        .unwrap();
    let found: Vec<_> = messages
        .iter()
        .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
        .collect();
    assert_eq!(found.len(), 1);

    server.shutdown().await.unwrap();
}

/// COPY/INSERT parity in a non-UTC session: offset-free timestamp strings
/// must be interpreted in the session timezone by both paths.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_session_timezone_parity() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_tz").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE copy_tz (case_id STRING PRIMARY KEY, ts TIMESTAMP, TIME INDEX(ts))",
        )
        .await
        .unwrap();

    client
        .simple_query("SET TIMEZONE TO 'Asia/Shanghai'")
        .await
        .unwrap();

    client
        .simple_query("INSERT INTO copy_tz VALUES ('insert', '2024-01-01 00:00:00')")
        .await
        .unwrap();
    let rows = feed_copy_in(
        &client,
        "COPY copy_tz (case_id, ts) FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from_static(b"copy,2024-01-01 00:00:00\n")],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    let messages = client
        .simple_query("SELECT case_id, CAST(ts AS BIGINT) FROM copy_tz ORDER BY case_id")
        .await
        .unwrap();
    let results: Vec<(String, String)> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => {
                Some((row.get(0)?.to_string(), row.get(1)?.to_string()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 2, "{results:?}");
    assert_eq!(results[0].0, "copy");
    assert_eq!(results[1].0, "insert");
    // The whole point: both paths store the same instant.
    assert_eq!(
        results[0].1, results[1].1,
        "COPY and INSERT must agree on offset-free timestamps: {results:?}"
    );
    // And it is the Asia/Shanghai interpretation, not UTC.
    assert_eq!(results[0].1, "1704038400000");

    server.shutdown().await.unwrap();
}

/// COPY OUT -> COPY IN must preserve timestamp instants in non-UTC
/// sessions: COPY OUT renders timestamps with an explicit session-tz
/// offset, which the timezone-aware COPY IN decoder honors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_out_in_timestamp_round_trip() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_out_in_tz").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE tz_src (host STRING, ts TIMESTAMP, TIME INDEX(ts));
             CREATE TABLE tz_dst (host STRING, ts TIMESTAMP, TIME INDEX(ts));
             INSERT INTO tz_src VALUES ('a', '2024-01-01 00:00:00'), ('b', '2024-07-01 12:30:00');",
        )
        .await
        .unwrap();

    client
        .simple_query("SET TIMEZONE TO 'Asia/Shanghai'")
        .await
        .unwrap();

    let mut exported = Vec::new();
    let mut out = Box::pin(
        client
            .copy_out("COPY (SELECT host, ts FROM tz_src ORDER BY ts) TO STDOUT WITH (FORMAT csv)")
            .await
            .unwrap(),
    );
    use futures::StreamExt;
    while let Some(chunk) = out.as_mut().next().await {
        exported.extend_from_slice(&chunk.unwrap());
    }
    // The export now carries explicit offsets.
    let text = String::from_utf8(exported.clone()).unwrap();
    assert!(
        text.contains("+08"),
        "COPY OUT should render timestamps with the session-tz offset, got: {text}"
    );

    let rows = feed_copy_in(
        &client,
        "COPY tz_dst (host, ts) FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from(exported)],
    )
    .await
    .unwrap();
    assert_eq!(rows, 2);

    // Epochs must match the source exactly.
    let compare = client
        .simple_query(
            "SELECT (SELECT CAST(ts AS BIGINT) FROM tz_src WHERE host='a') = (SELECT CAST(ts AS BIGINT) FROM tz_dst WHERE host='a') \
             AND (SELECT CAST(ts AS BIGINT) FROM tz_src WHERE host='b') = (SELECT CAST(ts AS BIGINT) FROM tz_dst WHERE host='b')",
        )
        .await
        .unwrap();
    let ok: Vec<_> = compare
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(ok, vec!["t"], "epochs must round-trip exactly");

    server.shutdown().await.unwrap();
}

/// `COPY ... TO STDOUT WITH (FORMAT arrow)` emits a standalone Arrow IPC
/// stream — schema, batches, end-of-stream marker and nothing else — that
/// a plain IPC reader decodes and `COPY ... FROM STDIN WITH (FORMAT arrow)`
/// re-imports byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_out_arrow_round_trip() {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::DataType;
    use arrow::ipc::reader::StreamReader;
    use futures::StreamExt;
    use std::io::Cursor;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_out_arrow").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE arrow_src (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX);
             CREATE TABLE arrow_dst (host STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX);
             INSERT INTO arrow_src VALUES ('a', 1.5, '2024-01-01 00:00:00'), ('b', NULL, '2024-01-01 00:00:01'), ('c', 3.0, '2024-01-01 00:00:02');",
        )
        .await
        .unwrap();
    // A non-UTC session must not leak into the binary payload.
    client
        .simple_query("SET TIMEZONE TO 'Asia/Shanghai'")
        .await
        .unwrap();

    async fn copy_out_arrow(client: &tokio_postgres::Client, sql: &str) -> Vec<u8> {
        let mut exported = Vec::new();
        let mut out = Box::pin(client.copy_out(sql).await.unwrap());
        while let Some(chunk) = out.as_mut().next().await {
            exported.extend_from_slice(&chunk.unwrap());
        }
        exported
    }

    let exported = copy_out_arrow(
        &client,
        "COPY (SELECT host, val, ts FROM arrow_src ORDER BY ts) TO STDOUT WITH (FORMAT arrow)",
    )
    .await;

    // A standard IPC reader sees the schema and rows, and stops exactly at
    // the end of the payload: no PGCOPY trailer or other bytes follow the
    // end-of-stream marker.
    let mut cursor = Cursor::new(exported.as_slice());
    let reader = StreamReader::try_new(&mut cursor, None).expect("valid Arrow IPC stream");
    let field_names: Vec<_> = reader
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(field_names, vec!["host", "val", "ts"]);
    let decoded: Vec<_> = reader.map(|rb| rb.unwrap()).collect();
    let rows: usize = decoded.iter().map(|rb| rb.num_rows()).sum();
    assert_eq!(rows, 3);
    let first = &decoded[0];
    assert_eq!(first.column(0).as_string::<i32>().value(0), "a");
    assert_eq!(
        first
            .column(1)
            .as_primitive::<arrow::datatypes::Float64Type>()
            .value(0),
        1.5
    );
    assert!(first.column(1).is_null(1));
    let ts = first
        .column(2)
        .as_primitive::<arrow::datatypes::TimestampMillisecondType>()
        .values();
    assert_eq!(
        ts[0], 1_704_067_200_000,
        "epoch millis, not session-local time"
    );
    assert_eq!(
        cursor.position() as usize,
        exported.len(),
        "bytes follow the Arrow IPC end-of-stream marker"
    );

    // The exact bytes re-import through the Arrow COPY IN path.
    let written = feed_copy_in(
        &client,
        "COPY arrow_dst FROM STDIN WITH (FORMAT arrow)",
        exported.chunks(1024).map(Bytes::copy_from_slice).collect(),
    )
    .await
    .unwrap();
    assert_eq!(written, 3);
    let messages = client
        .simple_query("SELECT host, CAST(ts AS BIGINT) AS ts_millis FROM arrow_dst ORDER BY ts")
        .await
        .unwrap();
    let rows: Vec<_> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(_) => Some((host_of(m, 0), host_of(m, 1))),
            _ => None,
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            ("a".to_string(), "1704067200000".to_string()),
            ("b".to_string(), "1704067201000".to_string()),
            ("c".to_string(), "1704067202000".to_string()),
        ]
    );
    let messages = client
        .simple_query(
            "SELECT COUNT(*) FROM arrow_dst WHERE (host = 'a' AND val = 1.5) OR (host = 'b' AND val IS NULL) OR (host = 'c' AND val = 3.0)",
        )
        .await
        .unwrap();
    let count = messages
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(_) => Some(host_of(m, 0)),
            _ => None,
        })
        .unwrap();
    assert_eq!(count, "3");

    // No matching rows still export a valid, empty IPC stream.
    let empty = copy_out_arrow(
        &client,
        "COPY (SELECT host, val, ts FROM arrow_src WHERE host = 'nope') TO STDOUT WITH (FORMAT arrow)",
    )
    .await;
    let reader =
        StreamReader::try_new(empty.as_slice(), None).expect("valid empty Arrow IPC stream");
    assert_eq!(reader.schema().fields().len(), 3);
    assert_eq!(reader.count(), 0);

    // Extended-protocol clients describe before executing. COPY describes
    // no columns, so a type the PostgreSQL wire cannot carry (a nested
    // list) still exports over `copy_out` instead of failing to prepare.
    let nested = copy_out_arrow(
        &client,
        "COPY (SELECT make_array(make_array(1, 2)) AS nested) TO STDOUT WITH (FORMAT arrow)",
    )
    .await;
    let reader = StreamReader::try_new(nested.as_slice(), None).expect("valid Arrow IPC stream");
    let schema = reader.schema();
    let DataType::List(inner) = schema.field(0).data_type() else {
        panic!("expected a list, got {schema}");
    };
    assert!(
        matches!(inner.data_type(), DataType::List(_)),
        "expected a nested list, got {schema}"
    );
    let batches: Vec<_> = reader.map(|rb| rb.unwrap()).collect();
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    // The single row is `[[1, 2]]`: one outer element holding a list of 1 and 2.
    let outer = batch.column(0).as_list::<i32>();
    let inner = outer.value(0);
    let inner = inner.as_list::<i32>();
    assert_eq!(inner.len(), 1);
    let values: Vec<i64> = inner
        .values()
        .as_primitive::<arrow::datatypes::Int64Type>()
        .values()
        .to_vec();
    assert_eq!(values, vec![1, 2]);

    // An unsupported format is an error, not a silent text export.
    let err = match client
        .copy_out("COPY (SELECT 1) TO STDOUT WITH (FORMAT parquet)")
        .await
    {
        Ok(_) => panic!("FORMAT parquet must be rejected"),
        Err(err) => err,
    };
    assert_eq!(err.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED));
    let message = err.as_db_error().map(|e| e.message().to_string());
    assert_eq!(
        message.as_deref(),
        Some("COPY TO STDOUT does not support format \"parquet\"")
    );
    // The rejected Parse leaves the session usable.
    assert!(!client.simple_query("SELECT 1").await.unwrap().is_empty());

    server.shutdown().await.unwrap();
}

/// A simple-query batch holding an unsupported COPY OUT format is rejected
/// as a whole, before any of its statements runs. Checking the format only
/// when encoding the output would apply the statements around the COPY while
/// the client sees nothing but the error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_out_rejected_format_fails_whole_batch() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_out_batch").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query(
            "CREATE TABLE batch_src (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX);
             CREATE TABLE batch_dst (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX);
             INSERT INTO batch_src VALUES ('a', '2024-01-01 00:00:00');",
        )
        .await
        .unwrap();

    let err = match client
        .simple_query(
            "INSERT INTO batch_dst VALUES ('before', '2024-01-01 00:00:01');
             COPY (SELECT host, ts FROM batch_src) TO STDOUT WITH (FORMAT parquet);
             INSERT INTO batch_dst VALUES ('after', '2024-01-01 00:00:02')",
        )
        .await
    {
        Ok(_) => panic!("the batch must be rejected"),
        Err(err) => err,
    };
    assert_eq!(err.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED));
    let message = err.as_db_error().map(|e| e.message().to_string());
    assert_eq!(
        message.as_deref(),
        Some("COPY TO STDOUT does not support format \"parquet\"")
    );

    // Neither the statement before the COPY nor the one after it ran.
    let messages = client
        .simple_query("SELECT COUNT(*) FROM batch_dst")
        .await
        .unwrap();
    let count = messages
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(_) => Some(host_of(m, 0)),
            _ => None,
        })
        .unwrap();
    assert_eq!(count, "0");
    // The session stays usable.
    assert!(!client.simple_query("SELECT 1").await.unwrap().is_empty());

    server.shutdown().await.unwrap();
}

/// A query the PostgreSQL compatibility parser cannot read falls through to
/// GreptimeDB's own parser, which turns `COPY ... TO STDOUT` into its inner
/// query. Such a query is rejected instead: answering a COPY with rows, or
/// skipping the format check, is the silent fallback this PR removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_out_in_unparsable_query_is_rejected() {
    use arrow::ipc::reader::StreamReader;
    use futures::StreamExt;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_out_unparsable").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    // `TIME INDEX` is not PostgreSQL syntax, so the whole batch fails to
    // parse and no COPY OUT format can be resolved for it.
    for copy in [
        "COPY (SELECT 1) TO STDOUT",
        "COPY (SELECT 1) TO STDOUT WITH (FORMAT csv)",
        "COPY (SELECT 1) TO STDOUT WITH (FORMAT arrow)",
        "COPY (SELECT 1) TO STDOUT WITH (FORMAT parquet)",
    ] {
        let sql = format!(
            "CREATE TABLE unparse_dst (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX); {copy}; INSERT INTO unparse_dst VALUES ('a', '2024-01-01 00:00:00')"
        );
        let err = match client.simple_query(&sql).await {
            Ok(_) => panic!("the batch must be rejected: {copy}"),
            Err(err) => err,
        };
        assert_eq!(err.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED), "{copy}");
        let message = err.as_db_error().map(|e| e.message().to_string());
        assert!(
            message
                .as_deref()
                .is_some_and(|m| m.starts_with("COPY ... TO STDOUT cannot be served")),
            "{message:?}"
        );
    }
    // Nothing in the rejected batches ran: creating the table afresh works.
    client
        .simple_query("CREATE TABLE unparse_dst (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX)")
        .await
        .unwrap();

    // The same COPY on its own parses and is served.
    let mut out = Box::pin(
        client
            .copy_out("COPY (SELECT 1) TO STDOUT WITH (FORMAT arrow)")
            .await
            .unwrap(),
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = out.as_mut().next().await {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(
        StreamReader::try_new(bytes.as_slice(), None)
            .unwrap()
            .count(),
        1
    );

    // GreptimeDB-only syntax inside the COPY's query is rejected the same
    // way over the extended protocol, where each statement is parsed alone.
    let err = match client
        .copy_out(
            "COPY (SELECT host, ts FROM unparse_dst ALIGN BY '1h') TO STDOUT WITH (FORMAT arrow)",
        )
        .await
    {
        Ok(_) => panic!("a COPY whose query is not PostgreSQL syntax must be rejected"),
        Err(err) => err,
    };
    assert_eq!(err.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED));
    assert!(
        err.as_db_error().is_some_and(|e| e
            .message()
            .starts_with("COPY ... TO STDOUT cannot be served")),
        "{err:?}"
    );
    assert!(!client.simple_query("SELECT 1").await.unwrap().is_empty());

    server.shutdown().await.unwrap();
}

/// Empty fields — quoted or not — import as NULL, matching the
/// file-based COPY ... FROM 'file.csv' behavior exactly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_empty_field_is_null() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_empty").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE empty_str (note STRING, ts TIMESTAMP, TIME INDEX(ts))")
        .await
        .unwrap();

    let rows = feed_copy_in(
        &client,
        "COPY empty_str (note, ts) FROM STDIN WITH (FORMAT csv)",
        vec![Bytes::from_static(
            b"plain,2024-01-01 00:00:00\n\"\",2024-01-01 00:00:01\n,2024-01-01 00:00:02\n",
        )],
    )
    .await
    .unwrap();
    assert_eq!(rows, 3);

    let messages = client
        .simple_query("SELECT note IS NULL AS is_null, note FROM empty_str ORDER BY ts")
        .await
        .unwrap();
    let rows: Vec<(bool, Option<String>)> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => {
                Some((row.get(0) == Some("t"), row.get(1).map(str::to_string)))
            }
            _ => None,
        })
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (false, Some("plain".to_string())));
    // Quoted empty string: NULL, exactly like the file-based COPY route.
    assert_eq!(rows[1], (true, None));
    // Unquoted empty field: NULL.
    assert_eq!(rows[2], (true, None));

    server.shutdown().await.unwrap();
}

/// `COPY FROM STDIN WITH (FORMAT influxdb)` ingests line protocol through
/// the same pipeline as the HTTP influxdb write endpoint: lines route to
/// their own measurements, tables are auto-created, and a batch behaves
/// like an HTTP write of the same bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_influxdb_line_protocol() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_influxdb").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let payload = b"monitor,host=hosta cpu=66.6,memory=1024 1663840496100023100\n\
                    monitor,host=hostb memory=1027 1663840496400340001\n\
                    weather,location=us-midwest temperature=82 1663840496100023102\n";

    // Feed byte-by-byte-ish: lines and UTF-8 may span CopyData chunks.
    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT influxdb)",
        payload.chunks(7).map(Bytes::copy_from_slice).collect(),
    )
    .await
    .unwrap();
    assert_eq!(rows, 3);

    let messages = client
        .simple_query("SELECT host, cpu, memory FROM monitor ORDER BY host")
        .await
        .unwrap();
    let rows: Vec<(String, String, String)> = messages
        .iter()
        .filter_map(|m| {
            let tokio_postgres::SimpleQueryMessage::Row(row) = m else {
                return None;
            };
            Some((
                row.get(0).unwrap_or("").to_string(),
                row.get(1).unwrap_or("").to_string(),
                row.get(2).unwrap_or("").to_string(),
            ))
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            ("hosta".into(), "66.6".into(), "1024.0".into()),
            ("hostb".into(), "".into(), "1027.0".into()),
        ]
    );

    let messages = client
        .simple_query("SELECT temperature FROM weather")
        .await
        .unwrap();
    let temps: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(temps, vec!["82.0".to_string()]);

    server.shutdown().await.unwrap();
}

/// The `precision` option carries the HTTP endpoint's semantics:
/// nanosecond timestamps by default, other units on request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_influxdb_precision() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_influxdb_prec").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT influxdb, precision 'ms')",
        vec![Bytes::from_static(b"prec,host=h v=1 1465839830100\n")],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    let messages = client
        .simple_query("SELECT CAST(greptime_timestamp AS BIGINT) FROM prec")
        .await
        .unwrap();
    let ts: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    // 1465839830100 ms == 1465839830100000000 ns
    assert_eq!(ts.len(), 1);
    let ts_ns: i64 = ts[0].parse().unwrap();
    assert_eq!(ts_ns, 1465839830100000000);

    server.shutdown().await.unwrap();
}

/// Records with newlines INSIDE quoted field values are one line-protocol
/// record: the parser owns record boundaries, so a CopyData chunk boundary
/// inside the quoted string — the case a naive line splitter breaks on —
/// must not split it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_influxdb_multiline_quoted_field() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_influxdb_ml").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    // A record whose string field value contains a physical newline, and
    // one with a backslash right before the newline (the parser skips the
    // escaped newline; also not a record boundary).
    let payload: Vec<u8> = b"mlog,host=a line=\"first\nsecond\" 100\n\
                              mlog,host=b line=\"tail\\\nmore\" 200\n"
        .to_vec();

    // Split exactly on the internal newline of the first record: chunk 1
    // ends after `first`, chunk 2 starts with the newline.
    let split_at = payload.windows(6).position(|w| w == b"first\n").unwrap() + b"first".len();
    let (head, tail) = payload.split_at(split_at);
    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT influxdb)",
        vec![Bytes::copy_from_slice(head), Bytes::copy_from_slice(tail)],
    )
    .await
    .unwrap();
    assert_eq!(rows, 2);

    let messages = client
        .simple_query("SELECT line FROM mlog ORDER BY host")
        .await
        .unwrap();
    let lines: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    // The quoted values keep their physical newlines: `first`, newline,
    // `second`; and `tail`, backslash, newline, `more` (a backslash only
    // escapes `\` and `"` in line-protocol strings, so it stays literal
    // before the newline).
    assert_eq!(
        lines,
        vec!["first\nsecond".to_string(), "tail\\\nmore".to_string()]
    );

    server.shutdown().await.unwrap();
}

/// A table-less payload is bounded by `postgres.max_copy_in_payload`,
/// 64 MiB by default: one byte over fails as bad copy data naming the
/// bound, before the buffered payload is handed to the line-protocol
/// pipeline, and the connection stays usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_influxdb_payload_limit() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_influxdb_cap").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    // A seed row, so "nothing of the rejected payload was written" is
    // observable on a table that exists.
    feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT influxdb)",
        vec![Bytes::from_static(b"m,host=seed v=0 1\n")],
    )
    .await
    .unwrap();

    // Several 1 MiB chunks over the default bound, none containing a
    // record boundary.
    let limit = 64 * 1024 * 1024;
    let chunk = Bytes::from(vec![b'x'; 1024 * 1024]);
    let mut chunks = Vec::new();
    while chunks.len() * chunk.len() <= limit {
        chunks.push(chunk.clone());
    }
    // The bound fires mid-stream; the error surfaces when the copy
    // completes (the sink buffers sends locally).
    let error = feed_copy_in(&client, "COPY FROM STDIN WITH (FORMAT influxdb)", chunks)
        .await
        .expect_err("expected the oversized payload to fail");
    let db_error = error.as_db_error().expect("expected a db error");
    assert_eq!(*db_error.code(), SqlState::BAD_COPY_FILE_FORMAT, "{error}");
    assert!(
        db_error
            .message()
            .contains("exceeds the 64.0MiB limit; split the import into multiple COPY statements"),
        "unexpected error: {error}"
    );

    // Only the seed row exists, and the connection stays usable.
    let rows = count_rows(&client, "SELECT count(*) FROM m").await;
    assert_eq!(rows, 1);

    server.shutdown().await.unwrap();
}

/// `postgres.max_copy_in_payload` is honored end to end: a payload one
/// byte over the configured bound is rejected whole, and 0 removes the
/// bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_influxdb_payload_bound_configurable() {
    init_default_ut_logging();
    const BOUND: usize = 1024 * 1024;
    // Valid line protocol a little over the bound, sent in several chunks.
    let mut lines = String::new();
    let mut expected: i64 = 0;
    while lines.len() <= BOUND {
        lines.push_str(&format!(
            "m,host=h{expected} v={expected} {}\n",
            1_000 + expected
        ));
        expected += 1;
    }
    let payload = Bytes::from(lines);
    let chunks: Vec<Bytes> = (0..payload.len())
        .step_by(64 * 1024)
        .map(|start| payload.slice(start..(start + 64 * 1024).min(payload.len())))
        .collect();

    let (_guard, server) = setup_pg_server_with_postgres_options(
        StorageType::File,
        "pg_copy_in_influxdb_cap_configured",
        PostgresOptions {
            max_copy_in_payload: ReadableSize::mb(1),
            ..Default::default()
        },
    )
    .await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;
    let error = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT influxdb)",
        chunks.clone(),
    )
    .await
    .expect_err("expected the configured bound to reject the payload");
    let db_error = error.as_db_error().expect("expected a db error");
    assert_eq!(*db_error.code(), SqlState::BAD_COPY_FILE_FORMAT, "{error}");
    assert!(
        db_error.message().contains("exceeds the 1.0MiB limit"),
        "unexpected error: {error}"
    );
    // The same connection is usable, and the rejected COPY never created m.
    assert_eq!(
        count_rows(&client, "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'm'").await,
        0
    );
    server.shutdown().await.unwrap();

    let (_guard, server) = setup_pg_server_with_postgres_options(
        StorageType::File,
        "pg_copy_in_influxdb_cap_unbounded",
        PostgresOptions {
            max_copy_in_payload: ReadableSize(0),
            ..Default::default()
        },
    )
    .await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;
    let rows = feed_copy_in(&client, "COPY FROM STDIN WITH (FORMAT influxdb)", chunks)
        .await
        .unwrap();
    assert_eq!(rows, expected as u64);
    assert_eq!(
        count_rows(&client, "SELECT count(*) FROM m").await,
        expected
    );
    server.shutdown().await.unwrap();
}

/// Runs a `count(*)` query and returns the single resulting value.
async fn count_rows(client: &tokio_postgres::Client, sql: &str) -> i64 {
    let messages = client.simple_query(sql).await.unwrap();
    let mut counts = messages.iter().filter_map(|message| match message {
        tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::parse::<i64>),
        _ => None,
    });
    let count = counts
        .next()
        .expect("one count row")
        .expect("a valid count");
    assert!(counts.next().is_none(), "exactly one count row");
    count
}

/// The regression for the retired line-splitter's failure mode: with
/// 32,767 ordinary records plus a multiline quoted record whose first
/// physical line lands exactly on the old 32,768-line flush threshold —
/// and a CopyData chunk boundary at the quoted value's internal newline —
/// the whole payload must still ingest as one request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_influxdb_flush_threshold_multiline() {
    init_default_ut_logging();
    let (_guard, server) =
        setup_pg_server(StorageType::File, "pg_copy_in_influxdb_threshold").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    // 32,767 ordinary records, then a record whose quoted value spans
    // three physical lines.
    let mut head = String::new();
    for i in 0..32_767 {
        head.push_str(&format!(
            "m,host=h{i} v={i} {}
",
            1_000 + i
        ));
    }
    head.push_str("mlog,host=z line=\"first\nsecond\nthird\" 99999");
    let tail = "
"
    .to_string();

    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT influxdb)",
        vec![
            Bytes::from(head.into_bytes()),
            Bytes::from(tail.into_bytes()),
        ],
    )
    .await
    .unwrap();
    assert_eq!(rows, 32_768);

    let messages = client.simple_query("SELECT line FROM mlog").await.unwrap();
    let lines: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(lines, vec!["first\nsecond\nthird".to_string()]);

    server.shutdown().await.unwrap();
}

/// Invalid UTF-8 fails the copy with a clear error and the connection
/// stays usable; a trailing record without a newline is still ingested.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_influxdb_invalid_utf8_and_trailing_record() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_influxdb_utf8").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    // Trailing record without a newline: accepted.
    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT influxdb)",
        vec![Bytes::from_static(b"m2,host=a v=7 300")],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    // Invalid UTF-8: the copy fails, the connection stays usable.
    let error = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT influxdb)",
        vec![Bytes::from_static(b"m3 v=1 100\n\xff\xfe")],
    )
    .await
    .unwrap_err();
    assert!(
        error
            .as_db_error()
            .map(|d| d.message().contains("not valid UTF-8"))
            .unwrap_or(false),
        "unexpected error: {error}"
    );
    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert!(!messages.is_empty());

    server.shutdown().await.unwrap();
}

/// `COPY FROM STDIN WITH (FORMAT otlp)` ingests one binary OTLP
/// ExportMetricsServiceRequest through the same pipeline as the OTLP/HTTP
/// endpoint — and validates binary (format code 1) COPY support, including
/// payloads split across CopyData chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_otlp_binary() {
    use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
    use otel_arrow_rust::proto::opentelemetry::common::v1::any_value;
    use otel_arrow_rust::proto::opentelemetry::common::v1::{AnyValue, KeyValue};
    use otel_arrow_rust::proto::opentelemetry::metrics::v1::number_data_point::Value;
    use otel_arrow_rust::proto::opentelemetry::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric,
    };
    use prost::Message;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_otlp").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "copy_otlp_gauge".into(),
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![
                            NumberDataPoint {
                                time_unix_nano: 1_700_000_000_000_000_000,
                                value: Some(Value::AsDouble(1.5)),
                                attributes: vec![KeyValue {
                                    key: "host".into(),
                                    value: Some(AnyValue {
                                        value: Some(any_value::Value::StringValue("a".into())),
                                    }),
                                }],
                                ..Default::default()
                            },
                            NumberDataPoint {
                                time_unix_nano: 1_700_000_001_000_000_000,
                                value: Some(Value::AsDouble(2.5)),
                                attributes: vec![KeyValue {
                                    key: "host".into(),
                                    value: Some(AnyValue {
                                        value: Some(any_value::Value::StringValue("b".into())),
                                    }),
                                }],
                                ..Default::default()
                            },
                        ],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let body = request.encode_to_vec();

    // Metrics must remain table-less, both with the default signal and
    // with an explicitly selected metrics signal.
    for sql in [
        "COPY forbidden_metrics FROM STDIN WITH (FORMAT otlp)",
        "COPY forbidden_metrics FROM STDIN WITH (FORMAT otlp, signal 'metrics')",
    ] {
        let error = client.simple_query(sql).await.unwrap_err();
        assert!(
            error
                .as_db_error()
                .is_some_and(|e| e.message().contains("must not name one")),
            "unexpected error: {error}"
        );
    }

    // Feed the binary payload in small chunks: the message spans CopyData
    // boundaries exactly like a large text payload would.
    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT otlp)",
        body.chunks(9).map(Bytes::copy_from_slice).collect(),
    )
    .await
    .unwrap();
    assert_eq!(rows, 2);

    let messages = client
        .simple_query("SELECT host, greptime_value FROM copy_otlp_gauge ORDER BY host")
        .await
        .unwrap();
    let rows: Vec<(String, String)> = messages
        .iter()
        .filter_map(|m| {
            let tokio_postgres::SimpleQueryMessage::Row(row) = m else {
                return None;
            };
            Some((
                row.get(0).unwrap_or("").to_string(),
                row.get(1).unwrap_or("").to_string(),
            ))
        })
        .collect();
    assert_eq!(
        rows,
        vec![("a".into(), "1.5".into()), ("b".into(), "2.5".into())]
    );

    // Garbage bytes fail the copy and the connection stays usable.
    let error = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT otlp)",
        vec![Bytes::from_static(b"\xff\xff\xff\xff")],
    )
    .await
    .unwrap_err();
    assert!(
        error
            .as_db_error()
            .map(|d| d.message().contains("invalid OTLP payload"))
            .unwrap_or(false),
        "unexpected error: {error}"
    );
    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert!(!messages.is_empty());

    server.shutdown().await.unwrap();
}

/// `COPY FROM STDIN WITH (FORMAT otlp, signal 'traces')` ingests one
/// binary ExportTraceServiceRequest through the same pipeline as the
/// OTLP/HTTP traces endpoint, honoring the trace-table-name option.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_otlp_traces() {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use prost::Message;
    use serde_json::json;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_otlp_traces").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let request: ExportTraceServiceRequest = serde_json::from_value(json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "copy-svc"}}
            ]},
            "scopeSpans": [{"spans": [{
                "traceId": "c05d7a4ec8e1f231f02ed6e8da8655b4",
                "spanId": "9630f2916e2f7909",
                "name": "copy-op",
                "kind": 2,
                "startTimeUnixNano": "1736480942444376000",
                "endTimeUnixNano": "1736480942444499000"
            }]}]
        }]
    }))
    .unwrap();

    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT otlp, signal 'traces', table_name 'copy_traces', pipeline_name 'greptime_trace_v2')",
        vec![Bytes::from(request.encode_to_vec())],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    let messages = client
        .simple_query("SELECT count(*) FROM copy_traces WHERE service_name = 'copy-svc'")
        .await
        .unwrap();
    let count: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(count, vec!["1".to_string()]);

    client
        .simple_query("CREATE DATABASE trace_dest")
        .await
        .unwrap();
    for (target, override_option, destination) in [
        ("", "", "opentelemetry_traces"),
        ("copy_target_traces", "", "copy_target_traces"),
        (
            "ignored_traces",
            ", table_name 'override_traces'",
            "override_traces",
        ),
        (
            "trace_dest.qualified_traces",
            "",
            "trace_dest.qualified_traces",
        ),
        (
            "greptime.trace_dest.ignored",
            ", table_name 'override_traces'",
            "trace_dest.override_traces",
        ),
    ] {
        let rows = feed_copy_in(
            &client,
            &format!("COPY {target} FROM STDIN WITH (FORMAT otlp, signal 'traces', pipeline_name 'greptime_trace_v2'{override_option})"),
            vec![Bytes::from(request.encode_to_vec())],
        )
        .await
        .unwrap();
        assert_eq!(rows, 1);
        let messages = client
            .simple_query(&format!(
                "SELECT count(*) FROM {destination} WHERE service_name = 'copy-svc'"
            ))
            .await
            .unwrap();
        assert!(
            messages.iter().any(|m| matches!(
                m,
                tokio_postgres::SimpleQueryMessage::Row(row) if row.get(0) == Some("1")
            )),
            "destination: {destination}, messages: {messages:?}"
        );
    }

    server.shutdown().await.unwrap();
}

/// `COPY FROM STDIN WITH (FORMAT otlp, signal 'logs')` ingests one
/// binary ExportLogsServiceRequest through the same pipeline as the
/// OTLP/HTTP logs endpoint, with the default log table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_otlp_logs() {
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use prost::Message;
    use serde_json::json;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_otlp_logs").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let request: ExportLogsServiceRequest = serde_json::from_value(json!({
        "resourceLogs": [{
            "resource": {"attributes": []},
            "scopeLogs": [{"logRecords": [{
                "timeUnixNano": "1736413568497632000",
                "severityNumber": 9,
                "severityText": "Info",
                "body": {"stringValue": "copied via postgres"},
                "traceId": "f665100a612542b69cc362fe2ae9d3bf",
                "spanId": "e58f01c4c69f4488"
            }]}]
        }]
    }))
    .unwrap();

    let error = client
        .simple_query("COPY copy_logs (body) FROM STDIN WITH (FORMAT otlp, signal 'logs')")
        .await
        .unwrap_err();
    assert!(
        error
            .as_db_error()
            .is_some_and(|e| e.message().contains("does not support a column list"))
    );

    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT otlp, signal 'logs')",
        vec![Bytes::from(request.encode_to_vec())],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    let messages = client
        .simple_query("SELECT count(*) FROM opentelemetry_logs WHERE body = 'copied via postgres'")
        .await
        .unwrap();
    let count: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(count, vec!["1".to_string()]);

    client
        .simple_query("CREATE DATABASE log_dest")
        .await
        .unwrap();
    for (target, override_option, destination) in [
        ("", ", table_name 'option_only_logs'", "option_only_logs"),
        ("copy_target_logs", "", "copy_target_logs"),
        (
            "ignored_logs",
            ", table_name 'override_logs'",
            "override_logs",
        ),
        ("log_dest.qualified_logs", "", "log_dest.qualified_logs"),
        (
            "greptime.log_dest.ignored",
            ", table_name 'override_logs'",
            "log_dest.override_logs",
        ),
    ] {
        let rows = feed_copy_in(
            &client,
            &format!("COPY {target} FROM STDIN WITH (FORMAT otlp, signal 'logs'{override_option})"),
            vec![Bytes::from(request.encode_to_vec())],
        )
        .await
        .unwrap();
        assert_eq!(rows, 1);
        let messages = client
            .simple_query(&format!(
                "SELECT count(*) FROM {destination} WHERE body = 'copied via postgres'"
            ))
            .await
            .unwrap();
        assert!(
            messages.iter().any(|m| matches!(
                m,
                tokio_postgres::SimpleQueryMessage::Row(row) if row.get(0) == Some("1")
            )),
            "destination: {destination}, messages: {messages:?}"
        );
    }

    server.shutdown().await.unwrap();
}

/// A metrics COPY honors the header-equivalent options: promoting all
/// resource attributes adds them as columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_otlp_metrics_options() {
    use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
    use prost::Message;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_otlp_mopts").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![otel_arrow_rust::proto::opentelemetry::metrics::v1::ResourceMetrics {
            resource: Some(otel_arrow_rust::proto::opentelemetry::resource::v1::Resource {
                attributes: vec![otel_arrow_rust::proto::opentelemetry::common::v1::KeyValue {
                    key: "deployment.environment".into(),
                    value: Some(otel_arrow_rust::proto::opentelemetry::common::v1::AnyValue {
                        value: Some(
                            otel_arrow_rust::proto::opentelemetry::common::v1::any_value::Value::StringValue("prod".into()),
                        ),
                    }),
                }],
                ..Default::default()
            }),
            scope_metrics: vec![otel_arrow_rust::proto::opentelemetry::metrics::v1::ScopeMetrics {
                metrics: vec![otel_arrow_rust::proto::opentelemetry::metrics::v1::Metric {
                    name: "copy_opt_gauge".into(),
                    data: Some(otel_arrow_rust::proto::opentelemetry::metrics::v1::metric::Data::Gauge(
                        otel_arrow_rust::proto::opentelemetry::metrics::v1::Gauge {
                            data_points: vec![otel_arrow_rust::proto::opentelemetry::metrics::v1::NumberDataPoint {
                                time_unix_nano: 1_700_000_000_000_000_000,
                                value: Some(otel_arrow_rust::proto::opentelemetry::metrics::v1::number_data_point::Value::AsDouble(42.0)),
                                ..Default::default()
                            }],
                        },
                    )),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };

    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT otlp, signal 'metrics', promote_all_resource_attrs)",
        vec![Bytes::from(request.encode_to_vec())],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    let messages = client
        .simple_query("SELECT count(*) FROM copy_opt_gauge WHERE deployment_environment = 'prod'")
        .await
        .unwrap();
    let count: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(count, vec!["1".to_string()]);

    server.shutdown().await.unwrap();
}

/// A payload whose data points are all rejected fails the copy with the
/// pipeline's reason — the same failure semantics as the HTTP route —
/// and the connection stays usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_otlp_all_rejected() {
    use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
    use otel_arrow_rust::proto::opentelemetry::metrics::v1::{
        AggregationTemporality, Histogram, HistogramDataPoint, Metric, ResourceMetrics,
        ScopeMetrics, metric,
    };
    use prost::Message;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_otlp_rej").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    // A delta histogram cannot be stored as-is: its single point is
    // rejected — the same trigger the OTLP suite uses for the HTTP
    // route's failure outcome.
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "copy_rejected_histogram".into(),
                    data: Some(metric::Data::Histogram(Histogram {
                        data_points: vec![HistogramDataPoint {
                            count: 1,
                            bucket_counts: vec![1],
                            explicit_bounds: vec![1.0, 2.0],
                            ..Default::default()
                        }],
                        aggregation_temporality: AggregationTemporality::Delta as i32,
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let error = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT otlp)",
        vec![Bytes::from(request.encode_to_vec())],
    )
    .await
    .unwrap_err();
    assert!(
        error
            .as_db_error()
            .map(|d| d.message().contains("rejected all"))
            .unwrap_or(false),
        "unexpected error: {error}"
    );
    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert!(!messages.is_empty());

    server.shutdown().await.unwrap();
}

/// `COPY FROM STDIN WITH (FORMAT promwrite)` ingests snappy- and zstd-
/// compressed Prometheus Remote Write v1 bodies through the same
/// ingestion core as `/v1/prometheus/write`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_v1() {
    use api::prom_store::remote::WriteRequest;
    use prost::Message;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_promwrite_v1").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let request = WriteRequest {
        timeseries: servers::prom_store::mock_timeseries(),
        ..Default::default()
    };
    let payload = request.encode_to_vec();
    for (sql, body) in [
        (
            "COPY FROM STDIN WITH (FORMAT promwrite)",
            servers::prom_store::snappy_compress(&payload).unwrap(),
        ),
        (
            "COPY FROM STDIN WITH (FORMAT promwrite, zstd)",
            zstd::stream::encode_all(payload.as_slice(), 0).unwrap(),
        ),
    ] {
        // Split either compression format across CopyData boundaries.
        let rows = feed_copy_in(
            &client,
            sql,
            body.chunks(16).map(Bytes::copy_from_slice).collect(),
        )
        .await
        .unwrap();
        assert_eq!(rows, 7);
    }

    // mock_timeseries writes metric1..metric3; verify one of them.
    let messages = client
        .simple_query("SELECT greptime_value FROM metric1 ORDER BY greptime_timestamp")
        .await
        .unwrap();
    let values: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(!values.is_empty(), "metric1 must have samples");

    server.shutdown().await.unwrap();
}

/// Production wiring shares Prom logical-table batching between HTTP and COPY,
/// including when the Prom HTTP endpoint is disabled. Ordinary tables keep the
/// direct-write fallback even when the logical batcher is enabled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_batching_parity() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU8, Ordering};
    use std::time::Duration;

    use api::greptime_proto::io::prometheus::write::v2::Sample;
    use api::prom_store::remote;
    use frontend::service_config::BatcherOptions;
    use frontend_server::FrontendServerBuilder;
    use prost::Message;
    use servers::batcher::BatchingProtocol;
    use servers::prom_remote_write::v2::test_util as remote_write_v2;

    // Exercise both permission gates through the real COPY/session and batching
    // wiring: 0 allows writes, 1 denies the action, 2 denies table access.
    #[derive(Default)]
    struct WritePermission(AtomicU8);
    impl auth::PermissionChecker for WritePermission {
        fn check_permission(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
        ) -> auth::error::Result<auth::PermissionResp> {
            Ok(
                if matches!(req, auth::PermissionReq::Action(auth::PROM_STORE_WRITE))
                    && self.0.load(Ordering::Relaxed) == 1
                {
                    auth::PermissionResp::Reject
                } else {
                    auth::PermissionResp::Allow
                },
            )
        }

        fn check_permission_with_table_targets(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
            targets: auth::PermissionTableTargets,
            _current_schema: Option<&str>,
        ) -> auth::error::Result<auth::PermissionResp> {
            if matches!(req, auth::PermissionReq::Action(auth::PROM_STORE_WRITE)) {
                assert!(
                    matches!(targets, auth::PermissionTableTargets::Resolved(ref t) if !t.is_empty())
                );
                if self.0.load(Ordering::Relaxed) == 2 {
                    return Ok(auth::PermissionResp::Reject);
                }
            }
            Ok(auth::PermissionResp::Allow)
        }
    }

    init_default_ut_logging();
    for (prom_batching, http_prom_enabled) in [(false, true), (true, true), (true, false)] {
        let checker = Arc::new(WritePermission::default());
        let plugins = common_base::Plugins::new();
        plugins.insert::<auth::PermissionCheckerRef>(checker.clone());
        let mut instance =
            crate::standalone::GreptimeDbStandaloneBuilder::new("pg_copy_prom_batch")
                .with_plugin(plugins.clone())
                .build()
                .await;
        let mut opts = instance.opts.clone();
        opts.http.addr = "127.0.0.1:0".into();
        opts.grpc.bind_addr = "127.0.0.1:0".into();
        opts.postgres.addr = "127.0.0.1:0".into();
        opts.prom_store.enable = http_prom_enabled;
        // An OTLP-only batcher must not opt Prom COPY into batching. Conversely,
        // the PostgreSQL-only Prom case must initialize without another endpoint.
        opts.otlp.enable = !prom_batching;
        let batcher_options = BatcherOptions {
            protocols: if prom_batching {
                vec![BatchingProtocol::Prom]
            } else {
                vec![BatchingProtocol::Otlp]
            },
            pending_rows_flush_interval: Duration::from_millis(10),
            ..Default::default()
        };
        // Cover both the legacy shared configuration and the logical-table
        // override. Neither opts into PostgreSQL SQL batching.
        opts.pending_rows_batcher.table.protocols.clear();
        if prom_batching && http_prom_enabled {
            opts.pending_rows_batcher.table = batcher_options;
        } else {
            opts.pending_rows_batcher.logical_table = Some(batcher_options);
        }
        let mut servers = FrontendServerBuilder::new(opts, instance.fe_instance().clone(), plugins)
            .build()
            .unwrap();
        servers.start_all().await.unwrap();
        let client = connect(servers.addr("POSTGRES_SERVER").unwrap().port()).await;

        client
            .simple_query(
                "CREATE TABLE copy_prom_direct (greptime_timestamp TIMESTAMP TIME INDEX, \
                 greptime_value DOUBLE) ENGINE=mito",
            )
            .await
            .unwrap();
        for (metric, eligible) in [("copy_prom_batched", true), ("copy_prom_direct", false)] {
            for version in [1, 2] {
                let timestamp = 1_700_000_000_000 + version;
                let payload = if version == 1 {
                    remote::WriteRequest {
                        timeseries: vec![remote::TimeSeries {
                            labels: vec![remote::Label {
                                name: "__name__".into(),
                                value: metric.into(),
                            }],
                            samples: vec![remote::Sample {
                                value: 42.0,
                                timestamp,
                            }],
                            ..Default::default()
                        }],
                        ..Default::default()
                    }
                    .encode_to_vec()
                } else {
                    remote_write_v2::request_with_labels_and_samples(
                        vec![("__name__", metric)],
                        vec![Sample {
                            value: 42.0,
                            timestamp,
                            ..Default::default()
                        }],
                    )
                    .encode_to_vec()
                };
                let body = servers::prom_store::snappy_compress(&payload).unwrap();
                let sql = format!("COPY FROM STDIN WITH (FORMAT promwrite, version {version})");
                for denied_gate in [1, 2] {
                    checker.0.store(denied_gate, Ordering::Relaxed);
                    let before = servers::metrics::FLUSH_TOTAL.get();
                    let error = feed_copy_in(&client, &sql, vec![Bytes::from(body.clone())])
                        .await
                        .unwrap_err();
                    assert_eq!(error.as_db_error().unwrap().code().code(), "42501");
                    assert_eq!(servers::metrics::FLUSH_TOTAL.get(), before);
                }
                checker.0.store(0, Ordering::Relaxed);
                let before = servers::metrics::FLUSH_TOTAL.get();
                let rows = feed_copy_in(&client, &sql, vec![Bytes::from(body)])
                    .await
                    .unwrap();
                assert_eq!(rows, 1);
                assert_eq!(
                    servers::metrics::FLUSH_TOTAL.get() - before,
                    u64::from(prom_batching && eligible),
                    "batcher selection: prom={prom_batching}, http={http_prom_enabled}, \
                     eligible={eligible}, version={version}"
                );
                // Default synchronous acknowledgement makes both paths visible
                // immediately, with COPY's exact affected-row count preserved.
                let rows = client
                    .simple_query(&format!(
                        "SELECT greptime_value FROM {metric} ORDER BY greptime_timestamp"
                    ))
                    .await
                    .unwrap();
                let values: Vec<_> = rows
                    .iter()
                    .filter_map(|message| match message {
                        tokio_postgres::SimpleQueryMessage::Row(row) => {
                            Some(row.get(0).unwrap().parse::<f64>().unwrap())
                        }
                        _ => None,
                    })
                    .collect();
                assert_eq!(values, vec![42.0; version as usize]);
            }
        }
        drop(client);
        servers.shutdown_all().await.unwrap();
        instance.guard.remove_all().await;
    }
}

/// `COPY FROM STDIN WITH (FORMAT promwrite, version 2)` ingests samples
/// through the shared v2 core and reports their written count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_v2() {
    use api::greptime_proto::io::prometheus::write::v2::Sample;
    use prost::Message;
    use servers::prom_remote_write::v2::test_util as remote_write_v2;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_promwrite_v2").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let request = remote_write_v2::request_with_labels_and_samples(
        vec![("__name__", "copy_promwrite_v2_gauge"), ("job", "copy")],
        vec![Sample {
            value: 42.0,
            timestamp: 1_700_000_000_000,
            ..Default::default()
        }],
    );
    let body = servers::prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT promwrite, version 2)",
        vec![Bytes::from(body)],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    let messages = client
        .simple_query("SELECT greptime_value FROM copy_promwrite_v2_gauge")
        .await
        .unwrap();
    let values: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(values, vec!["42.0".to_string()]);

    server.shutdown().await.unwrap();
}

/// The header-equivalent options flow through: a named physical table
/// routes the series, and a garbage body fails the copy with the
/// decoder's error while the connection stays usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_options_and_errors() {
    use api::prom_store::remote::WriteRequest;
    use prost::Message;

    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_promwrite_opt").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let request = WriteRequest {
        timeseries: servers::prom_store::mock_timeseries_new_label(),
        ..Default::default()
    };
    let body = servers::prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT promwrite, physical_table 'copy_phys')",
        vec![Bytes::from(body)],
    )
    .await
    .unwrap();
    assert!(rows > 0);

    // Garbage body: decode error, connection reusable.
    let error = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT promwrite)",
        vec![Bytes::from_static(b"not a snappy body")],
    )
    .await
    .unwrap_err();
    assert!(error.as_db_error().is_some(), "unexpected error: {error}");
    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert!(!messages.is_empty());

    server.shutdown().await.unwrap();
}

/// The COPY remote-write flush enforces the shared request-memory
/// quota: a payload whose decompressed size exceeds the configured
/// budget fails instead of consuming unbounded memory, matching the
/// HTTP endpoint's behavior under the same limiter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_memory_quota() {
    use api::prom_store::remote::WriteRequest;
    use prost::Message;

    init_default_ut_logging();
    // A standalone instance plus a pg server wired with a tiny shared
    // quota, as the frontend does for HTTP ingestion.
    let instance =
        crate::standalone::GreptimeDbStandaloneBuilder::new("pg_copy_in_promwrite_quota")
            .build()
            .await;
    let fe = instance.fe_instance().clone();
    let fe_pg_addr = format!("127.0.0.1:{}", common_test_util::ports::get_port());
    let opts = frontend::service_config::PostgresOptions {
        addr: fe_pg_addr.clone(),
        ..Default::default()
    };
    let tls = std::sync::Arc::new(
        servers::tls::ReloadableTlsServerConfig::try_new(opts.tls.clone()).unwrap(),
    );
    let runtime = {
        use common_runtime::runtime::BuilderBuild as _;
        let mut builder = common_runtime::Builder::default();
        builder.worker_threads(2);
        builder.thread_name("pg-runtime");
        builder.build().unwrap()
    };
    let pg_server = servers::postgres::PostgresServer::new(
        fe.clone(),
        fe.clone(),
        opts.tls.should_force_tls(),
        tls,
        0,
        runtime,
        None,
        None,
    )
    .with_influxdb_handler(fe.clone())
    .with_otlp_handler(fe.clone(), true)
    .with_memory_limiter(servers::request_memory_limiter::ServerMemoryLimiter::new(
        // A budget far below the decompressed payload below.
        64 * 1024,
        common_memory_manager::OnExhaustedPolicy::default(),
    ))
    .with_prom_remote_write(
        fe.clone(),
        Some(fe.clone()),
        true,
        false,
        Default::default(),
        None,
    );
    use servers::server::Server;
    let mut pg_server = Box::new(pg_server) as Box<dyn Server>;
    pg_server
        .start(fe_pg_addr.parse::<std::net::SocketAddr>().unwrap())
        .await
        .unwrap();
    let port = pg_server.bind_addr().unwrap().port();
    let client = connect(port).await;

    // A highly compressible v1 body: tiny compressed, large decompressed.
    let big_label = "x".repeat(512 * 1024);
    let request = WriteRequest {
        timeseries: vec![api::prom_store::remote::TimeSeries {
            labels: vec![api::prom_store::remote::Label {
                name: "__name__".into(),
                value: big_label,
            }],
            samples: vec![api::prom_store::remote::Sample {
                value: 1.0,
                timestamp: 1_700_000_000_000,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let body = servers::prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    assert!(
        body.len() < 64 * 1024,
        "the compressed body must fit the COPY limit"
    );

    let error = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT promwrite)",
        vec![Bytes::from(body)],
    )
    .await
    .unwrap_err();
    assert!(error.as_db_error().is_some(), "unexpected error: {error}");

    // The connection stays usable.
    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert!(!messages.is_empty());

    pg_server.shutdown().await.unwrap();
}

/// `COPY ... FROM STDIN WITH (FORMAT jsonl)` ingests newline-delimited
/// JSON objects through arrow-json — the same engine as file-based
/// `COPY FROM 'file.json'` — including objects split across CopyData
/// chunks, absent-key NULLs and session-timezone timestamp parsing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_jsonl_end_to_end() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_jsonl").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE js (host STRING, val DOUBLE, ts TIMESTAMP, TIME INDEX(ts))")
        .await
        .unwrap();

    let payload: Vec<u8> = br#"{"host":"a","val":1.5,"ts":"2024-01-01 00:00:00"}
{"host":"b","ts":"2024-01-01 00:00:01"}
{"val":3.5,"ts":"2024-01-01 00:00:02"}"#
        .to_vec();

    let rows = feed_copy_in(
        &client,
        "COPY js (host, val, ts) FROM STDIN WITH (FORMAT jsonl)",
        payload.chunks(13).map(Bytes::copy_from_slice).collect(),
    )
    .await
    .unwrap();
    assert_eq!(rows, 3);

    let messages = client
        .simple_query("SELECT host, val FROM js ORDER BY ts")
        .await
        .unwrap();
    let rows: Vec<(String, String)> = messages
        .iter()
        .filter_map(|m| {
            let tokio_postgres::SimpleQueryMessage::Row(row) = m else {
                return None;
            };
            Some((
                row.get(0).unwrap_or("").to_string(),
                row.get(1).unwrap_or("").to_string(),
            ))
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            ("a".into(), "1.5".into()),
            ("b".into(), "".into()),   // absent key -> NULL val
            ("".into(), "3.5".into()), // absent key -> NULL host
        ]
    );

    server.shutdown().await.unwrap();
}

/// Offset-free timestamp strings parse in the session timezone, like
/// SQL INSERT and the csv format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_jsonl_session_timezone_parity() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_jsonl_tz").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE js_tz (host STRING PRIMARY KEY, ts TIMESTAMP, TIME INDEX(ts))")
        .await
        .unwrap();
    client
        .simple_query("SET TIMEZONE TO 'Asia/Shanghai'")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO js_tz VALUES ('insert', '2024-01-01 00:00:00')")
        .await
        .unwrap();
    let rows = feed_copy_in(
        &client,
        "COPY js_tz (host, ts) FROM STDIN WITH (FORMAT jsonl)",
        vec![Bytes::from_static(
            br#"{"host":"copy","ts":"2024-01-01 00:00:00"}"#,
        )],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);

    // The same input string through INSERT and COPY must store the same
    // instant.
    let messages = client
        .simple_query("SELECT host, CAST(ts AS BIGINT) FROM js_tz ORDER BY host")
        .await
        .unwrap();
    let rows: Vec<(String, Option<String>)> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some((
                row.get(0).unwrap_or("").to_string(),
                row.get(1).map(str::to_string),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(rows.len(), 2, "both rows must exist: {rows:?}");
    assert_eq!(
        rows[0].1, rows[1].1,
        "INSERT and COPY must store the same instant: {rows:?}"
    );

    server.shutdown().await.unwrap();
}

/// Malformed JSON fails the copy with the decoder's error and the
/// connection stays usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_jsonl_errors() {
    init_default_ut_logging();
    let (_guard, server) = setup_pg_server(StorageType::File, "pg_copy_in_jsonl_err").await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE js_err (host STRING, ts TIMESTAMP, TIME INDEX(ts))")
        .await
        .unwrap();

    let error = feed_copy_in(
        &client,
        "COPY js_err (host, ts) FROM STDIN WITH (FORMAT jsonl)",
        vec![Bytes::from_static(
            br#"{"host":"a","ts":"not a timestamp"}"#,
        )],
    )
    .await
    .unwrap_err();
    assert!(error.as_db_error().is_some(), "unexpected error: {error}");

    let messages = client
        .simple_query("SELECT count(*) FROM js_err")
        .await
        .unwrap();
    let count: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(count, vec!["0".to_string()]);

    // The connection stays usable.
    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert!(!messages.is_empty());

    server.shutdown().await.unwrap();
}

/// Concurrent unfinished COPY requests share the receive-stage request
/// memory quota. The fits check covers only a request's OWN holdings;
/// cross-request contention is left to `acquire` and its policy: under
/// `Wait`, a second connection parks until the first releases (via a
/// client CopyFail here, so no decode is involved); under `Fail`, it is
/// rejected immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_shared_receive_quota() {
    init_default_ut_logging();

    // --- Wait policy (the default): B parks, then proceeds once A's
    // client abort (CopyFail) drops A's reservation.
    let server = quota_test_server(
        "pg_copy_in_pw_quota_wait",
        common_memory_manager::OnExhaustedPolicy::default(),
    )
    .await;
    let port = server.bind_addr().unwrap().port();

    let chunk = vec![b'x'; 48 * 1024];
    let client_a = connect(port).await;
    let client_b = connect(port).await;

    let mut sink_a = Box::pin(
        client_a
            .copy_in("COPY FROM STDIN WITH (FORMAT promwrite)")
            .await
            .unwrap(),
    );
    sink_a
        .as_mut()
        .send(Bytes::from(chunk.clone()))
        .await
        .unwrap();

    // B's chunk does not fit alongside A's holding: its acquisition
    // parks. The sink buffers sends locally, so drive it to completion.
    let mut sink_b = Box::pin(
        client_b
            .copy_in("COPY FROM STDIN WITH (FORMAT promwrite)")
            .await
            .unwrap(),
    );
    sink_b
        .as_mut()
        .send(Bytes::from(chunk.clone()))
        .await
        .unwrap();
    let b_finish = tokio::spawn(async move {
        let mut sink_b = sink_b;
        sink_b.as_mut().finish().await
    });
    // Let B's acquisition park, then release A's reservation by aborting
    // A's copy client-side (CopyFail drops the buffered state).
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    drop(sink_a);

    let b_result = b_finish.await.unwrap();
    match &b_result {
        // B got past the parked acquisition and reached the decoder,
        // which rejects the garbage body — the point is that it is NOT
        // the quota timeout.
        Err(e) => assert!(
            !e.to_string().contains("Timeout waiting for memory quota"),
            "B must be unblocked by A's release, got: {e}"
        ),
        Ok(rows) => assert!(*rows < 48 * 1024, "unexpected full success: {rows}"),
    }
    assert!(!client_b.simple_query("SELECT 1").await.unwrap().is_empty());
    server.shutdown().await.unwrap();

    // --- Fail policy: the same contention is rejected immediately.
    let server = quota_test_server(
        "pg_copy_in_pw_quota_fail",
        common_memory_manager::OnExhaustedPolicy::Fail,
    )
    .await;
    let port = server.bind_addr().unwrap().port();

    let client_a = connect(port).await;
    let client_b = connect(port).await;
    let mut sink_a = Box::pin(
        client_a
            .copy_in("COPY FROM STDIN WITH (FORMAT promwrite)")
            .await
            .unwrap(),
    );
    sink_a
        .as_mut()
        .send(Bytes::from(chunk.clone()))
        .await
        .unwrap();

    let mut sink_b = Box::pin(
        client_b
            .copy_in("COPY FROM STDIN WITH (FORMAT promwrite)")
            .await
            .unwrap(),
    );
    sink_b.as_mut().send(Bytes::from(chunk)).await.unwrap();
    let error = sink_b.as_mut().finish().await.unwrap_err();
    let message = error
        .as_db_error()
        .map(|d| d.message().to_string())
        .unwrap_or_default();
    assert!(
        message.to_lowercase().contains("memory"),
        "expected immediate memory rejection under Fail, got: {error}"
    );
    // A still holds its reservation; both connections stay usable.
    drop(sink_a);
    assert!(!client_a.simple_query("SELECT 1").await.unwrap().is_empty());
    assert!(!client_b.simple_query("SELECT 1").await.unwrap().is_empty());
    server.shutdown().await.unwrap();
}

/// CSV and JSONL reserve their decoder working set, including incomplete
/// records, and release it on quota/parse errors, CopyFail and disconnect.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_table_memory_quota() {
    use servers::request_memory_limiter::ServerMemoryLimiter;
    use std::time::Duration;

    init_default_ut_logging();
    let limiter = ServerMemoryLimiter::new(
        32 * 1024 * 1024,
        common_memory_manager::OnExhaustedPolicy::Fail,
    );
    let server = quota_test_server_with_limiter("pg_copy_table_quota", limiter.clone()).await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;
    client
        .simple_query("CREATE TABLE copy_quota (host STRING, ts TIMESTAMP TIME INDEX)")
        .await
        .unwrap();

    for (format, prefix, valid, invalid) in [
        ("csv", "\"", "a,2024-01-01\n", "a,not-a-timestamp\n"),
        (
            "jsonl",
            "{\"host\":\"",
            "{\"host\":\"a\",\"ts\":\"2024-01-01\"}\n",
            "{\"host\":\"a\",\"ts\":\"not-a-timestamp\"}\n",
        ),
    ] {
        let sql = format!("COPY copy_quota FROM STDIN WITH (FORMAT {format})");
        // One unfinished field across many messages used to grow uncharged.
        // Newlines in a quoted CSV field, like spaces in a JSON string, are data.
        let retained = if format == "csv" { "\n" } else { " " };
        let payload = format!("{prefix}{}", retained.repeat(2 * 1024 * 1024));
        let error = feed_copy_in(
            &client,
            &sql,
            payload
                .as_bytes()
                .chunks(4096)
                .map(Bytes::copy_from_slice)
                .collect(),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .as_db_error()
                .unwrap()
                .message()
                .to_lowercase()
                .contains("memory"),
            "{error}"
        );
        assert_eq!(error.as_db_error().unwrap().code().code(), "54000");
        client.simple_query("SELECT 1").await.unwrap();
        assert_eq!(limiter.used_bytes(), 0, "quota error: {format}");

        let blank = if format == "csv" {
            "\r\n\r\n"
        } else {
            " \t\r\n"
        };
        let padded = format!("{valid}{}{valid}", blank.repeat(512 * 1024));
        assert_eq!(
            feed_copy_in(&client, &sql, vec![Bytes::from(padded)])
                .await
                .unwrap(),
            2
        );
        assert_eq!(limiter.used_bytes(), 0);

        let error = feed_copy_in(
            &client,
            &sql,
            vec![Bytes::copy_from_slice(invalid.as_bytes())],
        )
        .await
        .unwrap_err();
        assert!(error.as_db_error().is_some());
        client.simple_query("SELECT 1").await.unwrap();
        assert_eq!(limiter.used_bytes(), 0, "parse error: {format}");

        // A large partial record remains charged between CopyData messages.
        let mut first = Box::pin(client.copy_in(&sql).await.unwrap());
        let baseline = limiter.used_bytes();
        assert!(baseline > 0);
        first
            .as_mut()
            .send(Bytes::from(format!("{prefix}{}", "x".repeat(1024 * 1024))))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while limiter.used_bytes() <= limiter.limit_bytes() - baseline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let second_client = connect(port).await;
        let error = match second_client.copy_in::<_, Bytes>(&sql).await {
            Ok(_) => panic!("concurrent {format} COPY must exceed the shared quota"),
            Err(error) => error,
        };
        assert!(
            error
                .as_db_error()
                .unwrap()
                .message()
                .to_lowercase()
                .contains("memory"),
            "{error}"
        );
        assert_eq!(error.as_db_error().unwrap().code().code(), "54000");
        drop(first); // CopyFail
        client.simple_query("SELECT 1").await.unwrap();
        assert_eq!(limiter.used_bytes(), 0, "CopyFail: {format}");

        assert_eq!(
            feed_copy_in(
                &client,
                &sql,
                vec![Bytes::copy_from_slice(valid.as_bytes())]
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(limiter.used_bytes(), 0, "success: {format}");

        // Abort the transport rather than sending CopyFail.
        let (disconnect_client, connection) =
            tokio_postgres::connect(&format!("host=127.0.0.1 port={port} dbname=public"), NoTls)
                .await
                .unwrap();
        let connection = tokio::spawn(connection);
        let sink = disconnect_client.copy_in::<_, Bytes>(&sql).await.unwrap();
        assert!(limiter.used_bytes() > 0);
        connection.abort();
        let _ = connection.await;
        drop(sink);
        drop(disconnect_client);
        tokio::time::timeout(Duration::from_secs(5), async {
            while limiter.used_bytes() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    server.shutdown().await.unwrap();
}

/// A second connection waiting to start must leave the available permits for
/// the first connection's frame and decoder growth.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_table_memory_waiting_connection() {
    use common_memory_manager::OnExhaustedPolicy;
    use servers::request_memory_limiter::ServerMemoryLimiter;
    use std::time::Duration;

    let limiter = ServerMemoryLimiter::new(32 * 1024 * 1024, OnExhaustedPolicy::default());
    let server = quota_test_server_with_limiter("pg_copy_table_wait", limiter.clone()).await;
    let port = server.bind_addr().unwrap().port();
    let a = connect(port).await;
    let b = connect(port).await;
    a.simple_query("CREATE TABLE copy_wait (host STRING, ts TIMESTAMP TIME INDEX)")
        .await
        .unwrap();
    let sql = "COPY copy_wait FROM STDIN WITH (FORMAT csv)";
    let mut first = Box::pin(a.copy_in(sql).await.unwrap());
    let other = limiter
        .acquire(limiter.limit_bytes() - limiter.used_bytes() - 2 * 1024)
        .await
        .unwrap();
    let second = b.copy_in::<_, Bytes>(sql);
    tokio::pin!(second);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut second)
            .await
            .is_err()
    );
    first
        .as_mut()
        .send(Bytes::from_static(b"ok,2024-01-01\n"))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), first.as_mut().finish())
            .await
            .unwrap()
            .unwrap(),
        1
    );
    drop(second.await.unwrap());
    b.simple_query("SELECT 1").await.unwrap();
    drop(other);
    assert_eq!(limiter.used_bytes(), 0);
    server.shutdown().await.unwrap();
}

/// A single frame can contain several batches. Admission follows the peak
/// batch, and successful completion releases even retained decoder capacity.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_table_memory_multi_batch() {
    use servers::request_memory_limiter::ServerMemoryLimiter;

    let limiter = ServerMemoryLimiter::new(
        64 * 1024 * 1024,
        common_memory_manager::OnExhaustedPolicy::Fail,
    );
    let server = quota_test_server_with_limiter("pg_copy_table_batches", limiter.clone()).await;
    let client = connect(server.bind_addr().unwrap().port()).await;
    client
        .simple_query("CREATE TABLE copy_batches (host STRING, ts TIMESTAMP TIME INDEX)")
        .await
        .unwrap();
    for (format, record) in [
        ("csv", "a,2024-01-01\n"),
        ("jsonl", "{\"host\":\"a\",\"ts\":\"2024-01-01\"}\n"),
    ] {
        let sql = format!("COPY copy_batches FROM STDIN WITH (FORMAT {format})");
        let count = 3 * 32768 + 1;
        let rows = feed_copy_in(&client, &sql, vec![Bytes::from(record.repeat(count))])
            .await
            .unwrap();
        assert_eq!(rows, count as u64);
        assert_eq!(limiter.used_bytes(), 0);
    }
    server.shutdown().await.unwrap();
}

/// A pg server with a tiny shared request-memory limiter carrying the
/// given policy, wired like the frontend does.
async fn quota_test_server(
    name: &str,
    policy: common_memory_manager::OnExhaustedPolicy,
) -> std::sync::Arc<Box<dyn servers::server::Server>> {
    quota_test_server_with_otlp_exemplars(name, policy, false).await
}

async fn quota_test_server_with_otlp_exemplars(
    name: &str,
    policy: common_memory_manager::OnExhaustedPolicy,
    otlp_store_exemplars: bool,
) -> std::sync::Arc<Box<dyn servers::server::Server>> {
    start_custom_pg_server(
        name,
        servers::request_memory_limiter::ServerMemoryLimiter::new(64 * 1024, policy),
        otlp_store_exemplars,
    )
    .await
}

async fn quota_test_server_with_limiter(
    name: &str,
    limiter: servers::request_memory_limiter::ServerMemoryLimiter,
) -> std::sync::Arc<Box<dyn servers::server::Server>> {
    start_custom_pg_server(name, limiter, false).await
}

async fn start_custom_pg_server(
    name: &str,
    limiter: servers::request_memory_limiter::ServerMemoryLimiter,
    otlp_store_exemplars: bool,
) -> std::sync::Arc<Box<dyn servers::server::Server>> {
    let instance = crate::standalone::GreptimeDbStandaloneBuilder::new(name)
        .with_otlp_store_exemplars(otlp_store_exemplars)
        .build()
        .await;
    let fe = instance.fe_instance().clone();
    let fe_pg_addr = format!("127.0.0.1:{}", common_test_util::ports::get_port());
    let opts = frontend::service_config::PostgresOptions {
        addr: fe_pg_addr.clone(),
        ..Default::default()
    };
    let tls = std::sync::Arc::new(
        servers::tls::ReloadableTlsServerConfig::try_new(opts.tls.clone()).unwrap(),
    );
    let runtime = {
        use common_runtime::runtime::BuilderBuild as _;
        let mut builder = common_runtime::Builder::default();
        builder.worker_threads(2);
        builder.thread_name("pg-runtime");
        builder.build().unwrap()
    };
    let pg_server = servers::postgres::PostgresServer::new(
        fe.clone(),
        fe.clone(),
        opts.tls.should_force_tls(),
        tls,
        0,
        runtime,
        None,
        None,
    )
    .with_influxdb_handler(fe.clone())
    .with_otlp_handler(fe.clone(), true)
    .with_prom_remote_write(fe.clone(), Some(fe), true, false, Default::default(), None)
    .with_memory_limiter(limiter);
    use servers::server::Server;
    let mut pg_server = Box::new(pg_server) as Box<dyn Server>;
    pg_server
        .start(fe_pg_addr.parse::<std::net::SocketAddr>().unwrap())
        .await
        .unwrap();
    std::sync::Arc::new(pg_server)
}

/// HTTP and COPY preserve the v1/v2 pipeline+exemplars contract across `store_exemplars`:
/// - v1 with storage off runs the pipeline on samples while dropping exemplars;
///   with storage on it rejects `"pipelines with exemplars"`.
/// - v2 with storage off ignores the pipeline and returns the aggregate metric
///   row count (`samples + histograms`); with storage on it rejects
///   `"pipelines with exemplars"` for retained exemplars, and without a pipeline
///   returns `samples + histograms + exemplars`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_v2_pipeline_exemplar_rejection() {
    use api::greptime_proto::io::prometheus::write::v2::{
        Exemplar, Histogram, Request, Sample, TimeSeries,
    };
    use api::prom_store::remote;
    use frontend_server::FrontendServerBuilder;
    use http::StatusCode;
    use prost::Message;
    use servers::http::HTTP_SERVER;
    use servers::http::test_helpers::TestClient;
    use servers::query_handler::PipelineHandler;
    use session::context::QueryContext;

    if servers::metrics::isolate_process_global_counter_test(
        module_path!(),
        "test_postgres_copy_in_prom_write_v2_pipeline_exemplar_rejection",
    ) {
        return;
    }

    init_default_ut_logging();

    let pipeline_yaml = r#"
processors:
  - letter:
      field: job
      method: upper
transform:
  - field: job
    type: string
    index: tag
  - field: greptime_value
    type: float64
  - field: greptime_timestamp
    type: epoch, ms
    index: timestamp
"#;

    let build_v1_body = |metric: &str, value: f64| {
        let request = remote::WriteRequest {
            timeseries: vec![remote::TimeSeries {
                labels: vec![
                    remote::Label {
                        name: "__name__".into(),
                        value: metric.into(),
                    },
                    remote::Label {
                        name: "job".into(),
                        value: "api".into(),
                    },
                ],
                samples: vec![remote::Sample {
                    value,
                    timestamp: 1_700_000_000_000,
                }],
                exemplars: vec![
                    remote::Exemplar {
                        labels: vec![remote::Label {
                            name: "trace_id".into(),
                            value: "t1".into(),
                        }],
                        value: 0.5,
                        timestamp: 1_700_000_000_000,
                    },
                    remote::Exemplar {
                        labels: vec![remote::Label {
                            name: "trace_id".into(),
                            value: "t2".into(),
                        }],
                        value: 0.75,
                        timestamp: 1_700_000_000_001,
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        servers::prom_store::snappy_compress(&request.encode_to_vec()).unwrap()
    };
    let copy_v1_body = build_v1_body(
        "copy_pw_v1_pipe_metric",
        f64::from_bits(0x7ff0_0000_0000_0002),
    );
    let http_v1_body = build_v1_body("http_pw_v1_pipe_metric", 1.0);

    let build_v2_body = |ts: i64| {
        let mut symbols = vec![String::new()];
        let push = |symbols: &mut Vec<String>, s: &str| -> u32 {
            match symbols.iter().position(|x| x == s) {
                Some(i) => i as u32,
                None => {
                    symbols.push(s.to_string());
                    (symbols.len() - 1) as u32
                }
            }
        };
        let name_ref = push(&mut symbols, "__name__");
        let sample_metric_ref = push(&mut symbols, "copy_pw_v2_exemplar_metric");
        let hist_metric_ref = push(&mut symbols, "copy_pw_v2_exemplar_hist");
        let job_ref = push(&mut symbols, "job");
        let api_ref = push(&mut symbols, "api");
        let trace_ref = push(&mut symbols, "trace_id");
        let trace_value_ref = push(&mut symbols, "trace-1");
        let request = Request {
            symbols,
            timeseries: vec![
                TimeSeries {
                    labels_refs: vec![name_ref, sample_metric_ref, job_ref, api_ref],
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: ts,
                        ..Default::default()
                    }],
                    histograms: Vec::new(),
                    exemplars: vec![Exemplar {
                        labels_refs: vec![trace_ref, trace_value_ref],
                        value: 1.0,
                        timestamp: ts,
                    }],
                    metadata: None,
                },
                TimeSeries {
                    labels_refs: vec![name_ref, hist_metric_ref, job_ref, api_ref],
                    samples: Vec::new(),
                    histograms: vec![Histogram {
                        timestamp: ts,
                        sum: 1.0,
                        ..Default::default()
                    }],
                    exemplars: vec![Exemplar {
                        labels_refs: vec![trace_ref, trace_value_ref],
                        value: 0.5,
                        timestamp: ts,
                    }],
                    metadata: None,
                },
            ],
        };
        servers::prom_store::snappy_compress(&request.encode_to_vec()).unwrap()
    };

    let dropped_v1 =
        servers::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["prometheus_v1"]);
    let dropped_v2 =
        servers::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["prometheus_v2"]);

    for store_exemplars in [false, true] {
        let mut instance = crate::standalone::GreptimeDbStandaloneBuilder::new(&format!(
            "pg_copy_in_pw_v2_pipex_{store_exemplars}"
        ))
        .build()
        .await;
        let fe = instance.fe_instance().clone();
        fe.insert_pipeline(
            "upper_job",
            "application/x-yaml",
            pipeline_yaml,
            QueryContext::arc(),
        )
        .await
        .unwrap();
        let mut opts = instance.opts.clone();
        opts.http.addr = "127.0.0.1:0".into();
        opts.postgres.addr = "127.0.0.1:0".into();
        opts.grpc.bind_addr = "127.0.0.1:0".into();
        opts.mysql.enable = false;
        opts.prom_store.store_exemplars = store_exemplars;
        let mut servers = FrontendServerBuilder::new(opts, fe, Default::default())
            .build()
            .unwrap();
        servers.start_all().await.unwrap();
        let http_client = TestClient::from_addr(servers.addr(HTTP_SERVER).unwrap());
        let client = connect(servers.addr("POSTGRES_SERVER").unwrap().port()).await;

        let v2_body = build_v2_body(1_700_000_000_000);
        if !store_exemplars {
            // HTTP v1 executes pipeline, drops exemplars, and writes uppercased job tag.
            let before_http_v1 = dropped_v1.get();
            let http_resp = http_client
                .post("/v1/prometheus/write")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .header("x-greptime-pipeline-name", "upper_job")
                .body(http_v1_body.clone())
                .send()
                .await;
            assert_eq!(
                http_resp.status(),
                StatusCode::NO_CONTENT,
                "{}",
                http_resp.text().await
            );
            assert_eq!(dropped_v1.get() - before_http_v1, 2);

            // COPY v1 executes pipeline, drops exemplars, and returns sample row count.
            let before_v1 = dropped_v1.get();
            let v1_rows = feed_copy_in(
                &client,
                "COPY FROM STDIN WITH (FORMAT promwrite, pipeline_name 'upper_job')",
                vec![Bytes::from(copy_v1_body.clone())],
            )
            .await
            .unwrap();
            assert_eq!(v1_rows, 1);
            assert_eq!(dropped_v1.get() - before_v1, 2);
            for table in ["http_pw_v1_pipe_metric", "copy_pw_v1_pipe_metric"] {
                let rows = client
                    .query(&format!("SELECT job, greptime_value FROM {table}"), &[])
                    .await
                    .unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get::<_, String>(0), "API");
                let value = rows[0].get::<_, f64>(1);
                if table == "copy_pw_v1_pipe_metric" {
                    assert!(value.is_nan());
                } else {
                    assert_eq!(value, 1.0);
                }
            }

            // COPY v2 accepts metric rows, ignores pipeline, and returns aggregate metric count.
            let before_v2 = dropped_v2.get();
            let v2_rows = feed_copy_in(
                &client,
                "COPY FROM STDIN WITH (FORMAT promwrite, version 2, pipeline_name 'upper_job')",
                vec![Bytes::from(v2_body)],
            )
            .await
            .unwrap();
            assert_eq!(v2_rows, 2);
            assert_eq!(dropped_v2.get() - before_v2, 2);
            let rows = client
                .query("SELECT job FROM copy_pw_v2_exemplar_metric", &[])
                .await
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get::<_, String>(0), "api");
            let exemplar_tables = client
                .query(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_name='greptime_physical_table_metrics_exemplar'",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(exemplar_tables[0].get::<_, i64>(0), 0);
        } else {
            // HTTP v1 and COPY v1/v2 reject pipeline_name when exemplars are retained.
            let http_resp = http_client
                .post("/v1/prometheus/write")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .header("x-greptime-pipeline-name", "upper_job")
                .body(http_v1_body.clone())
                .send()
                .await;
            assert_eq!(http_resp.status(), StatusCode::BAD_REQUEST);
            let text = http_resp.text().await;
            assert!(
                text.contains("pipelines with exemplars"),
                "unexpected HTTP error body: {text}"
            );

            for (sql, body) in [
                (
                    "COPY FROM STDIN WITH (FORMAT promwrite, pipeline_name 'upper_job')",
                    copy_v1_body.clone(),
                ),
                (
                    "COPY FROM STDIN WITH (FORMAT promwrite, version 2, pipeline_name 'upper_job')",
                    v2_body,
                ),
            ] {
                let error = feed_copy_in(&client, sql, vec![Bytes::from(body)])
                    .await
                    .unwrap_err();
                let message = error
                    .as_db_error()
                    .map(|d| d.message().to_string())
                    .unwrap_or_default();
                assert!(
                    message.contains("pipelines with exemplars"),
                    "unexpected error for `{sql}`: {error}"
                );
            }

            // Without the pipeline option, v2 ingests samples + histograms + exemplars.
            let rows = feed_copy_in(
                &client,
                "COPY FROM STDIN WITH (FORMAT promwrite, version 2)",
                vec![Bytes::from(build_v2_body(1_700_000_000_001))],
            )
            .await
            .unwrap();
            assert_eq!(rows, 4);
        }

        drop(client);
        drop(http_client);
        servers.shutdown_all().await.unwrap();
        instance.guard.remove_all().await;
    }
}

/// Chunked delivery has the same receive-quota behavior as a single
/// chunk: each chunk charges only its uncovered delta, so the limiter's
/// per-acquisition KiB rounding adds at most one rounding for the whole
/// stream. 48 KiB in 16-byte chunks (3072 acquisitions) fits a 64 KiB
/// budget where per-chunk full charges would retain ~3 MiB of permits
/// and reject.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_chunked_quota_parity() {
    init_default_ut_logging();
    let server = quota_test_server(
        "pg_copy_in_pw_quota_chunks",
        common_memory_manager::OnExhaustedPolicy::Fail,
    )
    .await;
    let port = server.bind_addr().unwrap().port();
    let client = connect(port).await;

    let payload: Vec<u8> = vec![b'x'; 48 * 1024];
    let mut sink = Box::pin(
        client
            .copy_in("COPY FROM STDIN WITH (FORMAT promwrite)")
            .await
            .unwrap(),
    );
    // 3072 chunks of 16 bytes: under per-chunk charging each acquisition
    // rounds up to 1 KiB, totalling ~3 MiB of permits — far past the
    // 64 KiB budget; delta charging holds only the payload's bytes.
    for chunk in payload.chunks(16) {
        sink.as_mut()
            .send(Bytes::copy_from_slice(chunk))
            .await
            .unwrap();
    }
    // The payload must have been accepted at the receive stage; the
    // garbage body then fails at decode (not with a quota error).
    let error = sink.as_mut().finish().await.unwrap_err();
    let message = error
        .as_db_error()
        .map(|d| d.message().to_string())
        .unwrap_or_default();
    assert!(
        !message.to_lowercase().contains("memory") && !message.contains("quota"),
        "chunked delivery must not exhaust the quota, got: {error} ({message})"
    );

    // The connection stays usable.
    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert!(!messages.is_empty());

    server.shutdown().await.unwrap();
}

/// A COPY must reject allocations that cannot fit alongside its own body,
/// rather than waiting for the body permits it cannot release until flush ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_prom_write_held_body_quota() {
    use std::time::Duration;

    init_default_ut_logging();
    let server = quota_test_server(
        "pg_copy_in_pw_held_body",
        common_memory_manager::OnExhaustedPolicy::Wait {
            timeout: Duration::from_secs(30),
        },
    )
    .await;
    let client = connect(server.bind_addr().unwrap().port()).await;

    // Incompressible bytes make both the compressed body and decompression
    // reservation fit individually, but not together. Rejection must precede
    // protobuf decoding, so the uncompressed contents need not be valid protobuf.
    let mut state = 1u32;
    let decoded: Vec<u8> = (0..48 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect();
    let body = servers::prom_store::snappy_compress(&decoded).unwrap();
    assert!(body.len() < 64 * 1024);
    assert!(body.len() + decoded.len() > 64 * 1024);

    assert_copy_rejects_held_body(&client, "COPY FROM STDIN WITH (FORMAT promwrite)", body).await;
    server.shutdown().await.unwrap();
}

/// Existing table-less formats enforce the same receive budget as Prometheus.
/// An oversized body is rejected before either format's decoder runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_buffered_receive_quota() {
    let server = quota_test_server(
        "pg_copy_buffered_receive_quota",
        common_memory_manager::OnExhaustedPolicy::Fail,
    )
    .await;
    let client = connect(server.bind_addr().unwrap().port()).await;
    for format in ["influxdb", "otlp"] {
        let error = feed_copy_in(
            &client,
            &format!("COPY FROM STDIN WITH (FORMAT {format})"),
            vec![Bytes::from(vec![b'x'; 65 * 1024])],
        )
        .await
        .unwrap_err();
        assert!(
            error
                .as_db_error()
                .unwrap()
                .message()
                .to_lowercase()
                .contains("memory")
        );
        assert!(!client.simple_query("SELECT 1").await.unwrap().is_empty());
    }
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_postgres_copy_in_otlp_held_body_quota() {
    use std::time::Duration;

    use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
    use otel_arrow_rust::proto::opentelemetry::common::v1::{AnyValue, KeyValue, any_value};
    use otel_arrow_rust::proto::opentelemetry::metrics::v1::{
        Exemplar, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, exemplar, metric,
        number_data_point,
    };
    use prost::Message;

    if servers::metrics::isolate_process_global_counter_test(
        module_path!(),
        "test_postgres_copy_in_otlp_held_body_quota",
    ) {
        return;
    }

    init_default_ut_logging();
    let server = quota_test_server_with_otlp_exemplars(
        "pg_copy_in_otlp_held_body",
        common_memory_manager::OnExhaustedPolicy::Wait {
            timeout: Duration::from_secs(30),
        },
        true,
    )
    .await;
    let client = connect(server.bind_addr().unwrap().port()).await;
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "copy_otlp_held_body".into(),
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: 1_700_000_000_000_000_000,
                            value: Some(number_data_point::Value::AsDouble(1.0)),
                            attributes: vec![KeyValue {
                                key: "host".into(),
                                value: Some(AnyValue {
                                    value: Some(any_value::Value::StringValue(
                                        "x".repeat(13 * 1024),
                                    )),
                                }),
                            }],
                            exemplars: vec![Exemplar {
                                time_unix_nano: 1_700_000_000_000_000_000,
                                value: Some(exemplar::Value::AsDouble(1.0)),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let body = request.encode_to_vec();
    let conversion = servers::otlp::metrics::to_grpc_insert_requests(
        request,
        &mut session::protocol_ctx::OtlpMetricCtx {
            with_metric_engine: true,
            store_exemplars: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(conversion.exemplars.len(), 1);
    let expansion =
        servers::exemplar::estimated_row_bytes([conversion.exemplars.as_slice()]).unwrap();
    assert!(body.len() < 64 * 1024);
    assert!(expansion < 64 * 1024);
    assert!(body.len() + expansion > 64 * 1024);

    assert_copy_rejects_held_body(&client, "COPY FROM STDIN WITH (FORMAT otlp)", body.clone())
        .await;
    server.shutdown().await.unwrap();

    // With default-off exemplar storage under the same tight quota, the payload succeeds,
    // drops the exemplar, writes the metric row, and skips creating `greptime_physical_table_metrics_exemplar`.
    let default_off_server = quota_test_server(
        "pg_copy_in_otlp_held_body_default_off",
        common_memory_manager::OnExhaustedPolicy::Wait {
            timeout: Duration::from_secs(30),
        },
    )
    .await;
    let default_off_client = connect(default_off_server.bind_addr().unwrap().port()).await;
    let dropped = servers::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["otlp"]);
    let before = dropped.get();
    let rows = feed_copy_in(
        &default_off_client,
        "COPY FROM STDIN WITH (FORMAT otlp)",
        vec![Bytes::from(body)],
    )
    .await
    .unwrap();
    assert_eq!(rows, 1);
    assert_eq!(dropped.get() - before, 1);
    let metric_rows = default_off_client
        .query("SELECT COUNT(*) FROM copy_otlp_held_body", &[])
        .await
        .unwrap();
    assert_eq!(metric_rows[0].get::<_, i64>(0), 1);
    let exemplar_tables = default_off_client
        .query(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name='greptime_physical_table_metrics_exemplar'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(exemplar_tables[0].get::<_, i64>(0), 0);
    default_off_server.shutdown().await.unwrap();
}

async fn assert_copy_rejects_held_body(client: &tokio_postgres::Client, sql: &str, body: Vec<u8>) {
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        feed_copy_in(client, sql, vec![Bytes::from(body)]),
    )
    .await
    .expect("COPY must reject promptly, not wait on its own body reservation")
    .unwrap_err();
    let message = error.as_db_error().unwrap().message();
    assert!(
        message.to_lowercase().contains("memory")
            && !message.contains("Timeout waiting for memory quota"),
        "expected a self-fit rejection, got: {message}"
    );
    assert!(!client.simple_query("SELECT 1").await.unwrap().is_empty());
}
