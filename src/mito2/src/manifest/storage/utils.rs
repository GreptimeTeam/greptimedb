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

const CHUNK_SIZE: usize = 64 * 1024 * 1024; // 64MB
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

/// Reads a checkpoint, delta or staging blob. The checkpoint pointer records the
/// uncompressed size, so it can skip a stat but cannot define the read range.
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
        .concurrent(*TRANSFER_CONCURRENCY)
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

/// Keeps the create condition on the upload itself, including multipart completion.
pub(crate) async fn write_manifest_object(
    store: &ObjectStore,
    path: &str,
    data: Buffer,
    if_not_exists: bool,
) -> object_store::Result<()> {
    let multipart = data.len() > CHUNK_SIZE && store.info().capability().write_can_multi();
    let mut write = store.write_with(path, data).if_not_exists(if_not_exists);
    if multipart {
        write = write.chunk(CHUNK_SIZE).concurrent(*TRANSFER_CONCURRENCY);
    }
    write.await?;
    Ok(())
}

/// Writes data to object store and caches the same encoded payload.
pub(crate) async fn write_and_put_cache(
    object_store: &ObjectStore,
    cache: Option<&ManifestCache>,
    path: &str,
    data: Vec<u8>,
) -> Result<()> {
    let cache_data = cache.map(|cache| (cache, data.clone()));
    write_manifest_object(object_store, path, data.into(), false)
        .await
        .context(OpenDalSnafu)?;

    // Put to cache if we cloned the data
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
    use object_store::ErrorKind;
    use object_store::services::S3;
    use object_store::test_util::{MockHttpServer, http_response};

    use super::*;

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

    #[tokio::test]
    async fn test_conditional_multipart_delta_rejects_existing_version() {
        let server = MockHttpServer::start(|head| {
            if head.starts_with("POST ") && head.contains("?uploads") {
                return http_response(
                    "200 OK",
                    &[],
                    "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>",
                );
            }
            if head.starts_with("PUT ") {
                return http_response("200 OK", &[("ETag", "\"part\"".into())], "");
            }
            if head.starts_with("POST ") && head.to_ascii_lowercase().contains("if-none-match: *") {
                return http_response("412 Precondition Failed", &[], "");
            }
            http_response("204 No Content", &[], "")
        })
        .await;
        let store = s3_store(&server);
        let data = vec![0; CHUNK_SIZE + 1].into();
        let err = write_manifest_object(&store, "delta", data, true)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err.kind(),
                ErrorKind::AlreadyExists | ErrorKind::ConditionNotMatch
            ),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn test_manifest_read_rejects_replaced_object() {
        let server = MockHttpServer::start(|head| {
            if head.starts_with("HEAD ") {
                return format!(
                    "HTTP/1.1 200 OK\r\nETag: \"old\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    CHUNK_SIZE + 1
                );
            }
            if head.to_ascii_lowercase().contains("if-match: \"old\"") {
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
                .any(|head| { head.to_ascii_lowercase().contains("range: bytes=") })
        );
    }
}
