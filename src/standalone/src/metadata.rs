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

use common_config::KvBackendConfig;
use common_error::ext::BoxedError;
use common_meta::kv_backend::{ClosableKvBackendRef, KvBackendRef};
use common_telemetry::{debug, info};
use log_store::raft_engine::RaftEngineBackend;
use snafu::{ResultExt, ensure};
use url::Url;

use crate::error::{InvalidUrlSchemeSnafu, OpenMetadataKvBackendSnafu, ParseUrlSnafu, Result};

/// Opens the metadata kvbackend, which the caller has to close on shutdown.
pub fn open_metadata_kvbackend(
    dir: String,
    config: KvBackendConfig,
) -> Result<ClosableKvBackendRef> {
    info!(
        "Creating metadata kvbackend with dir: {}, config: {:?}",
        dir, config
    );
    let kv_backend = RaftEngineBackend::try_open_with_cfg(dir, &config)
        .map_err(BoxedError::new)
        .context(OpenMetadataKvBackendSnafu)?;

    Ok(Arc::new(kv_backend))
}

/// Builds the metadata kvbackend.
pub fn build_metadata_kvbackend(dir: String, config: KvBackendConfig) -> Result<KvBackendRef> {
    open_metadata_kvbackend(dir, config).map(|kv_backend| kv_backend as KvBackendRef)
}

/// Builds the metadata kvbackend from a list of URLs.
pub fn build_metadata_kv_from_url(url: &str) -> Result<KvBackendRef> {
    debug!("Building metadata kvbackend from url: {}", url);
    let url = Url::parse(url).context(ParseUrlSnafu { url })?;
    ensure!(
        url.scheme() == "raftengine",
        InvalidUrlSchemeSnafu {
            scheme: url.scheme(),
        }
    );

    let path = normalize_raftengine_path(url.path());
    build_metadata_kvbackend(path, Default::default())
}

fn normalize_raftengine_path(path: &str) -> String {
    if cfg!(windows) {
        let mut path = path.replace('\\', "/");
        if let Some(stripped) = path.strip_prefix('/') {
            let bytes = stripped.as_bytes();
            if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
                path = stripped.to_string();
            }
        }
        path
    } else {
        path.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;

    #[test]
    fn test_metadata_url_errors() {
        assert!(matches!(
            build_metadata_kv_from_url("not a URL"),
            Err(Error::ParseUrl { url, .. }) if url == "not a URL"
        ));
        assert!(matches!(
            build_metadata_kv_from_url("http://localhost/metadata"),
            Err(Error::InvalidUrlScheme { scheme }) if scheme == "http"
        ));
    }
}
