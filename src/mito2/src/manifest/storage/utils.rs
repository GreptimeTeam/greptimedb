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

use std::sync::LazyLock;

use common_datasource::compression::CompressionType;
use common_telemetry::debug;
use object_store::{Buffer, Entry, ObjectStore};
use snafu::ResultExt;
use store_api::ManifestVersion;

use crate::cache::manifest_cache::ManifestCache;
use crate::error::{OpenDalSnafu, Result};

pub(crate) const CHUNK_SIZE: usize = 64 * 1024 * 1024; // 64 MiB
const DEFAULT_TRANSFER_CONCURRENCY: usize = 8;

/// Maximum concurrent parts per manifest read or write, read once on first use.
static TRANSFER_CONCURRENCY: LazyLock<usize> = LazyLock::new(|| {
    let value = std::env::var("GREPTIME_MANIFEST_TRANSFER_CONCURRENCY").ok();
    parse_transfer_concurrency(value.as_deref())
});

fn parse_transfer_concurrency(value: Option<&str>) -> usize {
    value
        .and_then(|v| v.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_TRANSFER_CONCURRENCY)
}

/// OpenDAL reserves task queues for the requested concurrency up front.
fn transfer_concurrency(size: u64, limit: usize) -> usize {
    size.div_ceil(CHUNK_SIZE as u64).min(limit as u64) as usize
}

/// Reads a checkpoint, delta or staging blob.
///
/// Pass the listed size for a delta, the uncompressed size for a checkpoint,
/// or `0` if unknown (e.g. staging). A small nonzero hint skips `stat`. For
/// unknown or large objects, stores supporting conditional range reads use
/// `stat` to get the stored length and ETag. The hint never sets the range.
pub(crate) async fn read_manifest_object(
    store: &ObjectStore,
    path: &str,
    size_hint: u64,
) -> object_store::Result<Buffer> {
    let capability = store.info().capability();
    if (size_hint != 0 && size_hint <= CHUNK_SIZE as u64)
        || !capability.stat()
        || !capability.read_with_if_match()
    {
        return store.read(path).await;
    }

    let metadata = store.stat(path).await?;
    let size = metadata.content_length();
    // Staging keys can be overwritten on retry. Never combine ranges from
    // different writes, even if the replacement has the same length.
    let Some(etag) = metadata
        .etag()
        .filter(|tag| !tag.starts_with("W/") && *tag != "*")
    else {
        return store.read(path).await;
    };
    if size <= CHUNK_SIZE as u64 {
        return store.read(path).await;
    }

    store
        .read_with(path)
        .range(0..size)
        .if_match(etag)
        .chunk(CHUNK_SIZE)
        .concurrent(transfer_concurrency(size, *TRANSFER_CONCURRENCY))
        .await
}

/// Gets and decodes the object payload cached under `key`.
///
/// Older remote fills cached decoded content. If decoding fails, discard the
/// entry and let the caller refill it from object storage. Remote decode and
/// checksum errors are still returned by the caller.
pub(crate) async fn get_from_cache_decoded(
    cache: Option<&ManifestCache>,
    key: &str,
    compress_type: CompressionType,
) -> Option<Vec<u8>> {
    let cache = cache?;
    let raw = cache.get_file(key).await?;
    match compress_type.decode(raw.as_slice()).await {
        Ok(data) => Some(data),
        Err(error) => {
            debug!(
                "Failed to decode cached manifest {}, removing entry: {}",
                key, error
            );
            cache.remove(key).await;
            None
        }
    }
}

/// Removes a manifest file from cache.
pub(crate) async fn remove_from_cache(cache: Option<&ManifestCache>, key: &str) {
    let Some(cache) = cache else {
        return;
    };
    cache.remove(key).await
}

/// Whether this object will be written in parts.
pub(crate) fn use_multipart_write(store: &ObjectStore, size: usize) -> bool {
    size > CHUNK_SIZE && store.info().capability().write_can_multi()
}

/// Keeps the create condition on the upload itself, including multipart completion.
pub(crate) async fn write_manifest_object(
    store: &ObjectStore,
    path: &str,
    data: Buffer,
    if_not_exists: bool,
) -> object_store::Result<()> {
    let size = data.len();
    let mut write = store.write_with(path, data).if_not_exists(if_not_exists);
    if use_multipart_write(store, size) {
        write = write
            .chunk(CHUNK_SIZE)
            .concurrent(transfer_concurrency(size as u64, *TRANSFER_CONCURRENCY));
    }
    write.await?;
    Ok(())
}

/// Writes data to object store and caches the same encoded payload.
pub(crate) async fn write_and_put_cache(
    object_store: &ObjectStore,
    cache: Option<&ManifestCache>,
    path: &str,
    data: impl Into<Buffer>,
) -> Result<()> {
    let data = data.into();
    let cache_data = cache.map(|cache| (cache, data.clone()));
    write_manifest_object(object_store, path, data, false)
        .await
        .context(OpenDalSnafu)?;

    if let Some((cache, data)) = cache_data {
        cache.put_file(path.to_string(), data).await;
    }

    Ok(())
}

/// Sorts the manifest files.
pub(crate) fn sort_manifests(entries: &mut [(ManifestVersion, Entry)]) {
    entries.sort_unstable_by_key(|(version, _)| *version);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use object_store::ErrorKind;
    use object_store::services::S3;
    use object_store::test_util::{MockHttpServer, http_response};
    use rstest::rstest;
    use tokio::sync::Notify;

    use super::*;
    use crate::error::Error;
    use crate::manifest::storage::ManifestObjectStore;

    #[test]
    fn test_transfer_concurrency_override() {
        assert_eq!(1, parse_transfer_concurrency(Some("1")));
        assert_eq!(16, parse_transfer_concurrency(Some("16")));
        for value in [None, Some(""), Some("0"), Some("-1"), Some("invalid")] {
            assert_eq!(
                DEFAULT_TRANSFER_CONCURRENCY,
                parse_transfer_concurrency(value)
            );
        }
    }

    #[test]
    fn test_transfer_concurrency_is_bounded_by_parts() {
        let chunk = CHUNK_SIZE as u64;
        assert_eq!(2, transfer_concurrency(chunk + 1, usize::MAX));
        assert_eq!(2, transfer_concurrency(2 * chunk, usize::MAX));
        assert_eq!(1, transfer_concurrency(2 * chunk, 1));
    }

    fn s3_store(server: &MockHttpServer) -> ObjectStore {
        ObjectStore::new(
            S3::default()
                .bucket("bucket")
                .region("us-east-1")
                .endpoint(&format!("http://127.0.0.1:{}", server.port))
                .skip_signature(),
        )
        .unwrap()
    }

    fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
        head.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }

    fn head_response(size: usize, etag: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
        )
    }

    async fn multipart_server(
        completions: &'static [u16],
        existing: Option<Vec<u8>>,
    ) -> MockHttpServer {
        let upload = AtomicUsize::new(0);
        MockHttpServer::start_async(move |head| {
            let response = if head.starts_with("POST ") && head.contains("?uploads") {
                let id = upload.fetch_add(1, Ordering::Relaxed) + 1;
                http_response(
                    "200 OK",
                    &[],
                    &format!("<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"),
                )
            } else if head.starts_with("PUT ") {
                http_response("200 OK", &[("ETag", "\"part\"".into())], "")
            } else if head.starts_with("POST ") && header(&head, "if-none-match") == Some("*") {
                match completions[upload.load(Ordering::Relaxed) - 1] {
                    409 => http_response(
                        "409 Conflict",
                        &[],
                        "<Error><Code>ConditionalRequestConflict</Code></Error>",
                    ),
                    412 => http_response("412 Precondition Failed", &[], ""),
                    200 => http_response(
                        "200 OK",
                        &[],
                        "<CompleteMultipartUploadResult><ETag>\"ok\"</ETag></CompleteMultipartUploadResult>",
                    ),
                    status => panic!("unexpected completion: {status}"),
                }
            } else if head.starts_with("DELETE ") {
                http_response("204 No Content", &[], "")
            } else if let Some(bytes) = &existing {
                let mut response = head_response(bytes.len(), "\"winner\"").into_bytes();
                if head.starts_with("GET ") {
                    response.extend_from_slice(bytes);
                }
                return std::future::ready(response);
            } else {
                http_response("404 Not Found", &[], "")
            };
            std::future::ready(response.into_bytes())
        })
        .await
    }

    fn conditional_store(server: &MockHttpServer) -> ManifestObjectStore {
        ManifestObjectStore::new(
            "/",
            s3_store(server),
            CompressionType::Uncompressed,
            Default::default(),
            None,
        )
        .with_conditional_publication(true)
        .unwrap()
    }

    #[rstest]
    #[case::same(true)]
    #[case::different(false)]
    #[tokio::test]
    async fn test_conditional_multipart_conflict_with_winner(#[case] same: bool) {
        let data = vec![0; CHUNK_SIZE];
        let winner = if same { data.as_slice() } else { b"other" };
        let existing = CompressionType::Gzip.encode(winner).await.unwrap();
        let size = existing.len() as u64;
        let server = multipart_server(&[409], Some(existing)).await;
        let mut store = conditional_store(&server);
        let result = store.save(1, data.as_slice()).await;
        if same {
            result.unwrap();
            assert_eq!(size, store.total_manifest_size());
        } else {
            assert!(
                matches!(
                    result,
                    Err(Error::ManifestVersionConflict { version: 1, .. })
                ),
                "{result:?}"
            );
            assert_eq!(0, store.total_manifest_size());
        }
        assert_eq!(
            1,
            server
                .request_heads()
                .iter()
                .filter(|head| head.contains("?uploads"))
                .count()
        );
    }

    #[rstest]
    #[case::retry(&[409, 200])]
    #[case::exhausted(&[409, 409])]
    #[case::precondition_failed(&[412])]
    #[tokio::test]
    async fn test_conditional_multipart_without_winner(#[case] completions: &'static [u16]) {
        let server = multipart_server(completions, None).await;
        let mut store = conditional_store(&server);
        let result = store.save(1, vec![0; CHUNK_SIZE].as_slice()).await;
        match completions {
            [409, 200] => {
                result.unwrap();
                assert!(store.total_manifest_size() > CHUNK_SIZE as u64);
            }
            [409, 409] => assert!(
                matches!(result, Err(Error::OpenDal { ref error, .. }) if error.kind() == ErrorKind::Conflict),
                "{result:?}"
            ),
            [412] => assert!(
                matches!(result, Err(Error::ManifestVersionConflict { .. })),
                "{result:?}"
            ),
            _ => unreachable!(),
        }

        let heads = server.request_heads();
        assert_eq!(
            completions.len(),
            heads
                .iter()
                .filter(|head| head.contains("?uploads"))
                .count()
        );
        let aborted = heads
            .iter()
            .filter(|head| head.starts_with("DELETE "))
            .map(|head| {
                let (_, query) = head.split_once("?uploadId=").unwrap();
                query.split_once(' ').unwrap().0.parse::<usize>().unwrap()
            })
            .collect::<Vec<_>>();
        let failed = completions
            .iter()
            .enumerate()
            .filter_map(|(i, &status)| (status != 200).then_some(i + 1))
            .collect::<Vec<_>>();
        assert_eq!(failed, aborted);

        for id in 1..=completions.len() {
            for part in 1..=2 {
                let query = format!("?partNumber={part}&uploadId={id} ");
                assert!(
                    heads
                        .iter()
                        .any(|head| head.starts_with("PUT ") && head.contains(&query)),
                    "{heads:?}"
                );
            }
            let query = format!("?uploadId={id} ");
            assert!(
                heads.iter().any(|head| head.starts_with("POST ")
                    && head.contains(&query)
                    && header(head, "if-none-match") == Some("*")),
                "{heads:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_manifest_read_reassembles_pinned_ranges() {
        let size = CHUNK_SIZE + 4;
        let tail_ready = Arc::new(Notify::new());
        let server = MockHttpServer::start_async(move |head| {
            let tail_ready = tail_ready.clone();
            async move {
                if head.starts_with("HEAD ") {
                    return head_response(size, "\"v1\"").into_bytes();
                }
                if header(&head, "range") == Some(&format!("bytes=0-{}", CHUNK_SIZE - 1)) {
                    // Hold the first response until the short tail has been served.
                    if *TRANSFER_CONCURRENCY > 1 {
                        tail_ready.notified().await;
                    }
                    let mut response = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{}/{size}\r\nContent-Length: {CHUNK_SIZE}\r\nConnection: close\r\n\r\n",
                        CHUNK_SIZE - 1
                    ).into_bytes();
                    response.resize(response.len() + CHUNK_SIZE, b'a');
                    response
                } else {
                    tail_ready.notify_one();
                    http_response(
                        "206 Partial Content",
                        &[("Content-Range", format!("bytes {CHUNK_SIZE}-{}/{size}", size - 1))],
                        "tail",
                    ).into_bytes()
                }
            }
        })
        .await;
        let store = s3_store(&server);
        // A checkpoint's uncompressed size differs from the stored length.
        let bytes = tokio::time::timeout(
            Duration::from_secs(10),
            read_manifest_object(&store, "manifest", 3 * CHUNK_SIZE as u64),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(size, bytes.len());
        assert!(
            bytes
                .slice(..CHUNK_SIZE)
                .all(|part| part.iter().all(|&b| b == b'a'))
        );
        assert_eq!(b"tail", bytes.slice(CHUNK_SIZE..).to_vec().as_slice());

        let heads = server.request_heads();
        let mut ranges = Vec::new();
        for head in heads.iter().filter(|head| head.starts_with("GET ")) {
            assert_eq!(Some("\"v1\""), header(head, "if-match"));
            ranges.push(header(head, "range").unwrap());
        }
        ranges.sort_unstable();
        assert_eq!(
            ranges,
            [
                format!("bytes=0-{}", CHUNK_SIZE - 1),
                format!("bytes={CHUNK_SIZE}-{}", size - 1),
            ]
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_manifest_read_without_strong_etag(
        #[values("W/\"old\"", "*")] etag: &'static str,
    ) {
        let server = MockHttpServer::start(move |head| {
            if head.starts_with("HEAD ") {
                return head_response(CHUNK_SIZE + 1, etag);
            }
            http_response("200 OK", &[], "replacement")
        })
        .await;
        let bytes = read_manifest_object(&s3_store(&server), "manifest", 0)
            .await
            .unwrap();
        assert_eq!(b"replacement", bytes.to_vec().as_slice());
        let heads = server.request_heads();
        assert_eq!(2, heads.len());
        assert!(heads[0].starts_with("HEAD "));
        assert!(heads[1].starts_with("GET "));
        assert_eq!(None, header(&heads[1], "range"));
        assert_eq!(None, header(&heads[1], "if-match"));
    }

    #[tokio::test]
    async fn test_manifest_read_rejects_replaced_object() {
        let server = MockHttpServer::start(|head| {
            if head.starts_with("HEAD ") {
                return head_response(CHUNK_SIZE + 1, "\"old\"");
            }
            if header(head, "if-match") == Some("\"old\"") {
                return http_response("412 Precondition Failed", &[], "");
            }
            http_response("200 OK", &[], "replacement")
        })
        .await;
        let store = s3_store(&server);

        let err = read_manifest_object(&store, "manifest", 0)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(
            server
                .request_heads()
                .iter()
                .any(|head| header(head, "range").is_some())
        );
    }
}
