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

mod cancellation;
pub mod context_auth;
pub mod database;
pub mod flight;
pub mod frontend_grpc_handler;
pub mod greptime_handler;
pub mod memory_limit;
pub mod region_server;

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use common_base::readable_size::ReadableSize;
use common_error::ext::RetryHint;
use common_error::status_code::{StatusCode, with_error_metadata};
use common_grpc::channel_manager::{
    DEFAULT_MAX_GRPC_RECV_MESSAGE_SIZE, DEFAULT_MAX_GRPC_SEND_MESSAGE_SIZE,
};
use common_telemetry::{error, info};
use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::tls::TlsOption;

pub type TonicResult<T> = std::result::Result<T, Status>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct GrpcOptions {
    /// The address to bind the gRPC server.
    pub bind_addr: String,
    /// The address to advertise to clients.
    pub server_addr: String,
    /// Max gRPC receiving(decoding) message size
    pub max_recv_message_size: ReadableSize,
    /// Max gRPC sending(encoding) message size
    pub max_send_message_size: ReadableSize,
    /// Compression mode in Arrow Flight service.
    pub flight_compression: FlightCompression,
    pub runtime_size: usize,
    #[serde(default = "Default::default")]
    pub tls: TlsOption,
    /// Maximum time that a channel may exist.
    /// Useful when the server wants to control the reconnection of its clients.
    /// Default to `None`, means infinite.
    #[serde(with = "humantime_serde")]
    pub max_connection_age: Option<Duration>,
    /// The HTTP/2 keep-alive interval.
    #[serde(with = "humantime_serde")]
    pub http2_keep_alive_interval: Duration,
    /// The HTTP/2 keep-alive timeout.
    #[serde(with = "humantime_serde")]
    pub http2_keep_alive_timeout: Duration,
    /// Whether to enable CORS, required by gRPC-Web clients in browsers.
    /// Only the frontend's public gRPC server honors it.
    pub enable_cors: bool,
    /// Origins allowed by CORS. Empty allows any origin.
    pub cors_allowed_origins: Vec<String>,
}

impl GrpcOptions {
    /// Detect the server address.
    #[cfg(not(target_os = "android"))]
    pub fn detect_server_addr(&mut self) {
        if self.server_addr.is_empty() {
            match local_ip_address::local_ip() {
                Ok(ip) => {
                    let port = port_from_bind_addr(&self.bind_addr);
                    let detected_addr = format_server_addr(ip, port);
                    info!("Using detected: {} as server address", detected_addr);
                    self.server_addr = detected_addr;
                }
                Err(e) => {
                    error!("Failed to detect local ip address: {}", e);
                }
            }
        }
    }

    #[cfg(target_os = "android")]
    pub fn detect_server_addr(&mut self) {
        if self.server_addr.is_empty() {
            common_telemetry::debug!("detect local IP is not supported on Android");
        }
    }

    /// Create a [GrpcServerConfig] from self's options.
    pub fn as_config(&self) -> GrpcServerConfig {
        GrpcServerConfig {
            max_recv_message_size: self.max_recv_message_size.as_bytes() as usize,
            max_send_message_size: self.max_send_message_size.as_bytes() as usize,
            tls: self.tls.clone(),
            max_connection_age: self.max_connection_age,
        }
    }
}

const DEFAULT_GRPC_ADDR_PORT: u16 = 4001;

fn port_from_bind_addr(bind_addr: &str) -> u16 {
    bind_addr
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok())
        .unwrap_or(DEFAULT_GRPC_ADDR_PORT)
}

fn format_server_addr(ip: IpAddr, port: u16) -> String {
    SocketAddr::new(ip, port).to_string()
}

const DEFAULT_INTERNAL_GRPC_ADDR_PORT: &str = "4010";

impl Default for GrpcOptions {
    fn default() -> Self {
        Self {
            bind_addr: format!("127.0.0.1:{}", DEFAULT_GRPC_ADDR_PORT),
            // If hostname is not set, the server will use the local ip address as the hostname.
            server_addr: String::new(),
            max_recv_message_size: DEFAULT_MAX_GRPC_RECV_MESSAGE_SIZE,
            max_send_message_size: DEFAULT_MAX_GRPC_SEND_MESSAGE_SIZE,
            flight_compression: FlightCompression::ArrowIpc,
            runtime_size: 8,
            tls: TlsOption::default(),
            max_connection_age: None,
            http2_keep_alive_interval: Duration::from_secs(10),
            http2_keep_alive_timeout: Duration::from_secs(3),
            enable_cors: false,
            cors_allowed_origins: Vec::new(),
        }
    }
}

impl GrpcOptions {
    /// Default options for internal gRPC server.
    /// The internal gRPC server is used for communication between different nodes in cluster.
    /// It is not exposed to the outside world.
    pub fn internal_default() -> Self {
        Self {
            bind_addr: format!("127.0.0.1:{}", DEFAULT_INTERNAL_GRPC_ADDR_PORT),
            // If hostname is not set, the server will use the local ip address as the hostname.
            server_addr: format!("127.0.0.1:{}", DEFAULT_INTERNAL_GRPC_ADDR_PORT),
            max_recv_message_size: DEFAULT_MAX_GRPC_RECV_MESSAGE_SIZE,
            max_send_message_size: DEFAULT_MAX_GRPC_SEND_MESSAGE_SIZE,
            flight_compression: FlightCompression::ArrowIpc,
            runtime_size: 8,
            tls: TlsOption::default(),
            max_connection_age: None,
            http2_keep_alive_interval: Duration::from_secs(10),
            http2_keep_alive_timeout: Duration::from_secs(3),
            enable_cors: false,
            cors_allowed_origins: Vec::new(),
        }
    }

    pub fn with_bind_addr(mut self, bind_addr: &str) -> Self {
        self.bind_addr = bind_addr.to_string();
        self
    }

    pub fn with_server_addr(mut self, server_addr: &str) -> Self {
        self.server_addr = server_addr.to_string();
        self
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum FlightCompression {
    /// Disable all compression in Arrow Flight service.
    #[default]
    None,
    /// Enable only transport layer compression (zstd).
    Transport,
    /// Enable only payload compression (lz4)
    ArrowIpc,
    /// Enable all compression.
    All,
}

impl FlightCompression {
    pub fn transport_compression(&self) -> bool {
        self == &FlightCompression::Transport || self == &FlightCompression::All
    }

    pub fn arrow_compression(&self) -> bool {
        self == &FlightCompression::ArrowIpc || self == &FlightCompression::All
    }
}
/// Grpc Server configuration
#[derive(Debug, Clone)]
pub struct GrpcServerConfig {
    // Max gRPC receiving(decoding) message size
    pub max_recv_message_size: usize,
    // Max gRPC sending(encoding) message size
    pub max_send_message_size: usize,
    pub tls: TlsOption,
    /// Maximum time that a channel may exist.
    /// Useful when the server wants to control the reconnection of its clients.
    /// Default to `None`, means infinite.
    pub max_connection_age: Option<Duration>,
}

impl Default for GrpcServerConfig {
    fn default() -> Self {
        Self {
            max_recv_message_size: DEFAULT_MAX_GRPC_RECV_MESSAGE_SIZE.as_bytes() as usize,
            max_send_message_size: DEFAULT_MAX_GRPC_SEND_MESSAGE_SIZE.as_bytes() as usize,
            tls: TlsOption::default(),
            max_connection_age: None,
        }
    }
}

fn unsupported(message: &'static str) -> Status {
    with_error_metadata(
        Status::unimplemented(message),
        StatusCode::Unsupported,
        RetryHint::NonRetryable,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};
    #[test]
    fn test_port_from_bind_addr() {
        assert_eq!(3002, port_from_bind_addr("127.0.0.1:3002"));
        assert_eq!(3002, port_from_bind_addr("[::]:3002"));
        assert_eq!(
            3002,
            port_from_bind_addr("greptimedb-metasrv.default.svc.cluster.local:3002")
        );
        assert_eq!(
            DEFAULT_GRPC_ADDR_PORT,
            port_from_bind_addr("invalid-bind-addr")
        );
    }

    #[test]
    fn test_format_server_addr() {
        assert_eq!(
            "127.0.0.1:3002",
            format_server_addr(IpAddr::V4(Ipv4Addr::LOCALHOST), 3002)
        );
        assert_eq!(
            "[::1]:3002",
            format_server_addr(IpAddr::V6(Ipv6Addr::LOCALHOST), 3002)
        );
    }
}
