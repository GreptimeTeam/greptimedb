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

use serde::{Deserialize, Serialize};
use servers::tls::TlsOption;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MysqlOptions {
    /// Enterprise PROXY protocol policy for the MySQL listener.
    #[cfg(feature = "enterprise")]
    #[serde(
        default,
        skip_serializing_if = "servers::proxy_protocol::ProxyProtocolOptions::is_off"
    )]
    pub proxy_protocol: servers::proxy_protocol::ProxyProtocolOptions,
    pub enable: bool,
    pub addr: String,
    #[serde(default = "Default::default")]
    pub tls: TlsOption,
    pub reject_no_database: Option<bool>,
    /// Server-side keep-alive time.
    ///
    /// Set to 0 (default) to disable.
    #[serde(default = "Default::default")]
    #[serde(with = "humantime_serde")]
    pub keep_alive: std::time::Duration,
    pub prepared_stmt_cache_size: usize,
}

impl Default for MysqlOptions {
    fn default() -> Self {
        Self {
            #[cfg(feature = "enterprise")]
            proxy_protocol: Default::default(),
            enable: true,
            addr: "127.0.0.1:4002".to_string(),
            tls: TlsOption::default(),
            reject_no_database: None,
            keep_alive: std::time::Duration::from_secs(0),
            prepared_stmt_cache_size: 10000,
        }
    }
}
