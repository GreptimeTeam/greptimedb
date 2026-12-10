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

use std::fmt::Display;
use std::future::Future;
use std::path;
use std::sync::Arc;

use common_error::root_source;
use common_telemetry::{debug, error, info, warn};
use opendal::layers::{
    LoggingInterceptor, LoggingLayer, RetryEvent, RetryInterceptor, RetryLayer, TracingLayer,
};
use opendal::raw::{
    Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore, OpStat,
    OpWrite, Operation, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat, Service, ServiceInfo,
    Servicer, oio,
};
use opendal::services::FS_SCHEME;
use opendal::{ErrorKind, HttpTransporter, OperationContext};
use opendal_http_transport_reqwest::ReqwestTransport;
use snafu::ResultExt;

use crate::config::HttpClientConfig;
use crate::{ObjectStore, error};

/// Returns true if the object store is not backed by local filesystem.
pub fn is_object_storage(object_store: &ObjectStore) -> bool {
    object_store.info().scheme() != FS_SCHEME
}

/// Join two paths and normalize the output dir.
///
/// The output dir is always ends with `/`. e.g.
/// - `/a/b` join `c` => `/a/b/c/`
/// - `/a/b` join `/c/` => `/a/b/c/`
///
/// All internal `//` will be replaced by `/`.
pub fn join_dir(parent: &str, child: &str) -> String {
    // Always adds a `/` to the output path.
    let output = format!("{parent}/{child}/");
    normalize_dir(&output)
}

/// Modified from the `opendal::raw::normalize_root`
///
/// # The different
///
/// It doesn't always append `/` ahead of the path,
/// It only keeps `/` ahead if the original path starts with `/`.
///
/// Make sure the directory is normalized to style like `abc/def/`.
///
/// # Normalize Rules
///
/// - All whitespace will be trimmed: ` abc/def ` => `abc/def`
/// - All leading / will be trimmed: `///abc` => `abc`
/// - Internal // will be replaced by /: `abc///def` => `abc/def`
/// - Empty path will be `/`: `` => `/`
/// - **(Removed❗️)** ~~Add leading `/` if not starts with: `abc/` => `/abc/`~~
/// - Add trailing `/` if not ends with: `/abc` => `/abc/`
///
/// Finally, we will got path like `/path/to/root/`.
pub fn normalize_dir(v: &str) -> String {
    let has_root = v.starts_with('/');
    let mut v = v
        .split('/')
        .filter(|v| !v.is_empty())
        .collect::<Vec<&str>>()
        .join("/");
    if has_root {
        v.insert(0, '/');
    }
    if !v.ends_with('/') {
        v.push('/')
    }
    v
}

/// Push `child` to `parent` dir and normalize the output path.
///
/// - Path endswith `/` means it's a dir path.
/// - Otherwise, it's a file path.
pub fn join_path(parent: &str, child: &str) -> String {
    let output = format!("{parent}/{child}");
    normalize_path(&output)
}

/// Make sure all operation are constructed by normalized path:
///
/// - Path endswith `/` means it's a dir path.
/// - Otherwise, it's a file path.
///
/// # Normalize Rules
///
/// - All whitespace will be trimmed: ` abc/def ` => `abc/def`
/// - Repeated leading / will be trimmed: `///abc` => `/abc`
/// - Internal // will be replaced by /: `abc///def` => `abc/def`
/// - Empty path will be `/`: `` => `/`
pub fn normalize_path(path: &str) -> String {
    // - all whitespace has been trimmed.
    let path = path.trim();

    // Fast line for empty path.
    if path.is_empty() {
        return "/".to_string();
    }

    let has_leading = path.starts_with('/');
    let has_trailing = path.ends_with('/');

    let mut p = path
        .split('/')
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>()
        .join("/");

    // If path is not starting with `/` but it should
    if !p.starts_with('/') && has_leading {
        p.insert(0, '/');
    }

    // If path is not ending with `/` but it should
    if !p.ends_with('/') && has_trailing {
        p.push('/');
    }

    p
}

/// Attaches instrument layers to the object store.
pub fn with_instrument_layers(object_store: ObjectStore, path_label: bool) -> ObjectStore {
    object_store
        .layer(LoggingLayer::new(DefaultLoggingInterceptor))
        .layer(TracingLayer::new())
        .layer(crate::layers::build_prometheus_metrics_layer(path_label))
}

tokio::task_local! {
    static NO_WRITE_RETRIES: ();
}

/// Runs an operation with write retries disabled on stores configured by [`with_retry_layers`].
pub async fn without_write_retries<F: Future>(operation: F) -> F::Output {
    NO_WRITE_RETRIES.scope((), operation).await
}

/// Adds retry layer to the object store.
pub fn with_retry_layers(object_store: ObjectStore) -> ObjectStore {
    object_store.layer(WriteRetryLayer)
}

#[derive(Debug)]
struct WriteRetryLayer;

impl Layer for WriteRetryLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        let retrying = RetryLayer::new()
            .with_jitter()
            .with_notify(PrintDetailedError)
            .apply_service(inner.clone());
        Arc::new(WriteRetryService { inner, retrying })
    }
}

#[derive(Debug)]
struct WriteRetryService {
    inner: Servicer,
    retrying: Servicer,
}

impl Service for WriteRetryService {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.retrying.info()
    }

    fn capability(&self) -> opendal::Capability {
        self.retrying.capability()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> opendal::Result<RpCreateDir> {
        self.retrying.create_dir(ctx, path, args).await
    }

    async fn stat(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpStat,
    ) -> opendal::Result<RpStat> {
        self.retrying.stat(ctx, path, args).await
    }

    fn read(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRead,
    ) -> opendal::Result<Self::Reader> {
        self.retrying.read(ctx, path, args)
    }

    fn write(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpWrite,
    ) -> opendal::Result<Self::Writer> {
        // Select the underlying writer before any asynchronous buffering or upload.
        if NO_WRITE_RETRIES.try_with(|_| ()).is_ok() {
            self.inner.write(ctx, path, args)
        } else {
            self.retrying.write(ctx, path, args)
        }
    }

    fn delete(&self, ctx: &OperationContext) -> opendal::Result<Self::Deleter> {
        self.retrying.delete(ctx)
    }

    fn list(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpList,
    ) -> opendal::Result<Self::Lister> {
        self.retrying.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> opendal::Result<Self::Copier> {
        self.retrying.copy(ctx, from, to, args)
    }

    fn compose(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCompose,
    ) -> opendal::Result<Self::Composer> {
        self.retrying.compose(ctx, path, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> opendal::Result<RpRename> {
        self.retrying.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> opendal::Result<RpRestore> {
        self.retrying.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> opendal::Result<RpPresign> {
        self.retrying.presign(ctx, path, args).await
    }
}

static LOGGING_TARGET: &str = "opendal::services";

struct LoggingContext<'a>(&'a [(&'a str, &'a str)]);

impl Display for LoggingContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, (k, v)) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, " {}={}", k, v)?;
            } else {
                write!(f, "{}={}", k, v)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, Default)]
pub struct DefaultLoggingInterceptor;

impl LoggingInterceptor for DefaultLoggingInterceptor {
    #[inline]
    fn log(
        &self,
        info: &ServiceInfo,
        operation: Operation,
        context: &[(&str, &str)],
        message: &str,
        err: Option<&opendal::Error>,
    ) {
        if let Some(err) = err {
            let root = root_source(err);
            // Print error if it's unexpected, otherwise in error.
            if err.kind() == ErrorKind::Unexpected {
                error!(
                    target: LOGGING_TARGET,
                    "service={} name={} {}: {operation} {message} {err:#?}, root={root:#?}",
                    info.scheme(),
                    info.name(),
                    LoggingContext(context),
                );
            } else {
                debug!(
                    target: LOGGING_TARGET,
                    "service={} name={} {}: {operation} {message} {err}, root={root:?}",
                    info.scheme(),
                    info.name(),
                    LoggingContext(context),
                );
            };
        }

        debug!(
            target: LOGGING_TARGET,
            "service={} name={} {}: {operation} {message}",
            info.scheme(),
            info.name(),
            LoggingContext(context),
        );
    }
}

/// Builds an [`OperationContext`] with a custom HTTP transport from `config`.
pub(crate) fn build_http_context(config: &HttpClientConfig) -> error::Result<OperationContext> {
    if config.skip_ssl_validation {
        common_telemetry::warn!(
            "Skipping SSL validation for object storage HTTP client. Please ensure the environment is trusted."
        );
    }

    let client = reqwest::ClientBuilder::new()
        .pool_max_idle_per_host(config.pool_max_idle_per_host as usize)
        .connect_timeout(config.connect_timeout)
        .pool_idle_timeout(config.pool_idle_timeout)
        .timeout(config.timeout)
        .danger_accept_invalid_certs(config.skip_ssl_validation)
        .build()
        .context(error::BuildHttpClientSnafu)?;
    let transport = HttpTransporter::new(ReqwestTransport::new(client));
    Ok(OperationContext::new().with_http_transport(transport))
}

pub fn clean_temp_dir(dir: &str) -> error::Result<()> {
    if path::Path::new(&dir).exists() {
        info!("Begin to clean temp storage directory: {}", dir);
        std::fs::remove_dir_all(dir).context(error::RemoveDirSnafu { dir })?;
        info!("Cleaned temp storage directory: {}", dir);
    }

    Ok(())
}

/// PrintDetailedError is a retry interceptor that prints error in Debug format in retrying.
pub struct PrintDetailedError;

// PrintDetailedError is a retry interceptor that prints error in Debug format in retrying.
impl RetryInterceptor for PrintDetailedError {
    fn intercept(&self, event: RetryEvent<'_>) {
        warn!(
            "Retry after {}s, error: {:#?}",
            event.retry_after.as_secs_f64(),
            event.err
        );
    }
}

#[cfg(test)]
mod tests {
    use opendal::services::Fs;

    use super::*;
    use crate::ObjectStore;
    use crate::util::is_object_storage;

    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn test_write_retry_can_be_disabled_per_operation() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::layers::mock::{self, Write};

        struct RetryOnce {
            inner: mock::Writer,
            failed: bool,
        }

        impl Write for RetryOnce {
            async fn write(&mut self, bytes: mock::Buffer) -> mock::Result<()> {
                if self.failed {
                    self.inner.write(bytes).await
                } else {
                    self.failed = true;
                    Err(
                        mock::Error::new(mock::ErrorKind::Unexpected, "temporary write failure")
                            .set_temporary(),
                    )
                }
            }

            async fn close(&mut self) -> mock::Result<mock::Metadata> {
                self.inner.close().await
            }

            async fn abort(&mut self) -> mock::Result<()> {
                self.inner.abort().await
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let abort_retry = Arc::new(AtomicBool::new(false));
        let retried = abort_retry.clone();
        let mock = mock::MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if path == "single-attempt" && retried.swap(true, Ordering::SeqCst) {
                    panic!("the single-attempt write opened a second writer");
                }
                Box::new(RetryOnce {
                    inner,
                    failed: false,
                })
            }))
            .build()
            .unwrap();
        let store = with_retry_layers(
            ObjectStore::new(Fs::default().root(dir.path().to_str().unwrap()))
                .unwrap()
                .layer(mock),
        );
        let result = without_write_retries(async {
            store
                .write_with("single-attempt", "data")
                .chunk(64 * 1024 * 1024)
                .await
        })
        .await;
        assert!(result.is_err());
        store.write("retry", "data").await.unwrap();
        assert!(store.exists("retry").await.unwrap());
    }

    #[test]
    fn test_normalize_dir() {
        assert_eq!("/", normalize_dir("/"));
        assert_eq!("/", normalize_dir(""));
        assert_eq!("/test/", normalize_dir("/test"));
    }

    #[test]
    fn test_join_dir() {
        assert_eq!("/", join_dir("", ""));
        assert_eq!("/", join_dir("/", ""));
        assert_eq!("/", join_dir("", "/"));
        assert_eq!("/", join_dir("/", "/"));
        assert_eq!("/a/", join_dir("/a", ""));
        assert_eq!("a/b/c/", join_dir("a/b", "c"));
        assert_eq!("/a/b/c/", join_dir("/a/b", "c"));
        assert_eq!("/a/b/c/", join_dir("/a/b", "c/"));
        assert_eq!("/a/b/c/", join_dir("/a/b", "/c/"));
        assert_eq!("/a/b/c/", join_dir("/a/b", "//c"));
    }

    #[test]
    fn test_join_path() {
        assert_eq!("/", join_path("", ""));
        assert_eq!("/", join_path("/", ""));
        assert_eq!("/", join_path("", "/"));
        assert_eq!("/", join_path("/", "/"));
        assert_eq!("a/", join_path("a", ""));
        assert_eq!("/a", join_path("/", "a"));
        assert_eq!("a/b/c.txt", join_path("a/b", "c.txt"));
        assert_eq!("/a/b/c.txt", join_path("/a/b", "c.txt"));
        assert_eq!("/a/b/c/", join_path("/a/b", "c/"));
        assert_eq!("/a/b/c/", join_path("/a/b", "/c/"));
        assert_eq!("/a/b/c.txt", join_path("/a/b", "//c.txt"));
        assert_eq!("abc/def", join_path(" abc", "/def "));
        assert_eq!("/abc", join_path("//", "/abc"));
        assert_eq!("abc/def", join_path("abc/", "//def"));
    }

    #[test]
    fn test_fs_is_not_object_storage() {
        let object_store = ObjectStore::new(Fs::default().root("/tmp")).unwrap();

        assert_eq!(FS_SCHEME, object_store.info().scheme());
        assert!(!is_object_storage(&object_store));
    }
}
