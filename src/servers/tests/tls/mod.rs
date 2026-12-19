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

use servers::install_default_crypto_provider;
use servers::tls::{ReloadableTlsServerConfig, TlsMode, TlsOption, maybe_watch_server_tls_config};

#[test]
fn test_tls_file_change_watch() {
    common_telemetry::init_default_ut_logging();
    let _ = install_default_crypto_provider();

    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("server.crt");
    let key_path = dir.path().join("server.key");

    std::fs::copy("tests/ssl/server.crt", &cert_path).expect("failed to copy cert to tmpdir");
    std::fs::copy("tests/ssl/server-rsa.key", &key_path).expect("failed to copy key to tmpdir");

    assert!(std::fs::exists(&cert_path).unwrap());
    assert!(std::fs::exists(&key_path).unwrap());

    let server_tls = TlsOption {
        mode: TlsMode::Require,
        cert_path: cert_path
            .clone()
            .into_os_string()
            .into_string()
            .expect("failed to convert path to string"),
        key_path: key_path
            .clone()
            .into_os_string()
            .into_string()
            .expect("failed to convert path to string"),
        ca_cert_path: String::new(),
        watch: true,
    };

    let server_config = Arc::new(
        ReloadableTlsServerConfig::try_new(server_tls).expect("failed to create server config"),
    );
    maybe_watch_server_tls_config(server_config.clone()).expect("failed to watch server config");

    assert_eq!(0, server_config.get_version());
    assert!(server_config.get_config().is_some());

    let tmp_file = key_path.with_extension("tmp");
    std::fs::copy("tests/ssl/server-pkcs8.key", &tmp_file).expect("Failed to copy temp key file");
    std::fs::rename(&tmp_file, &key_path).expect("Failed to rename temp key file");

    const MAX_RETRIES: usize = 30;
    let mut retries = 0;
    let mut version_updated = false;

    while retries < MAX_RETRIES {
        if server_config.get_version() > 0 {
            version_updated = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        retries += 1;
    }

    assert!(version_updated, "TLS config did not reload in time");
    assert!(server_config.get_version() > 0);
    assert!(server_config.get_config().is_some());
}
