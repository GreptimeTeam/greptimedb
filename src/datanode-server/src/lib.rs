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

#![cfg_attr(debug_assertions, recursion_limit = "256")]

use std::net::SocketAddr;
use std::sync::Arc;

use common_config::Configurable;
use servers::grpc::GrpcServer;
use servers::grpc::builder::GrpcServerBuilder;
use servers::http::HttpServerBuilder;
use servers::metrics_handler::MetricsHandler;
use servers::server::{ServerHandler, ServerHandlers};
use snafu::ResultExt;

use datanode::config::DatanodeOptions;
use datanode::error::{ParseAddrSnafu, Result, TomlFormatSnafu};
use datanode::region_server::RegionServer;

/// Builds the gRPC and HTTP listeners for a datanode.
pub struct DatanodeServerBuilder<'a> {
    opts: &'a DatanodeOptions,
    grpc_server: Option<GrpcServer>,
    enable_http_service: bool,
}

impl<'a> DatanodeServerBuilder<'a> {
    pub fn new(opts: &'a DatanodeOptions) -> Self {
        Self {
            opts,
            grpc_server: None,
            enable_http_service: false,
        }
    }

    pub fn with_grpc_server(self, grpc_server: GrpcServer) -> Self {
        Self {
            grpc_server: Some(grpc_server),
            ..self
        }
    }

    pub fn with_default_grpc_server(mut self, region_server: &RegionServer) -> Self {
        let grpc_server = Self::grpc_server_builder(self.opts, region_server).build();
        self.grpc_server = Some(grpc_server);
        self
    }

    pub fn enable_http_service(self) -> Self {
        Self {
            enable_http_service: true,
            ..self
        }
    }

    pub fn build(mut self) -> Result<ServerHandlers> {
        let handlers = ServerHandlers::default();

        if let Some(grpc_server) = self.grpc_server.take() {
            let addr: SocketAddr = self.opts.grpc.bind_addr.parse().context(ParseAddrSnafu {
                addr: &self.opts.grpc.bind_addr,
            })?;
            let handler: ServerHandler = (Box::new(grpc_server), addr);
            handlers.insert(handler);
        }

        if self.enable_http_service {
            let http_server = HttpServerBuilder::new(self.opts.http.clone())
                .with_metrics_handler(MetricsHandler)
                .with_greptime_config_options(self.opts.to_toml().context(TomlFormatSnafu)?)
                .build();
            let addr: SocketAddr = self.opts.http.addr.parse().context(ParseAddrSnafu {
                addr: &self.opts.http.addr,
            })?;
            let handler: ServerHandler = (Box::new(http_server), addr);
            handlers.insert(handler);
        }

        Ok(handlers)
    }

    pub fn grpc_server_builder(
        opts: &DatanodeOptions,
        region_server: &RegionServer,
    ) -> GrpcServerBuilder {
        GrpcServerBuilder::new(opts.grpc.as_config(), region_server.runtime())
            .flight_handler(Arc::new(region_server.clone()))
            .region_server_handler(Arc::new(region_server.clone()))
    }
}

#[cfg(test)]
mod tests {
    use api::v1::HealthCheckRequest;
    use api::v1::health_check_client::HealthCheckClient;
    use servers::grpc::GRPC_SERVER;

    use super::DatanodeServerBuilder;
    use datanode::config::DatanodeOptions;
    use datanode::tests::mock_region_server;

    #[tokio::test]
    async fn test_default_grpc_server_health_check_is_reachable() {
        // Arrange
        let opts = DatanodeOptions {
            grpc: servers::grpc::GrpcOptions::default().with_bind_addr("127.0.0.1:0"),
            ..Default::default()
        };
        let region_server = mock_region_server();
        let mut services = DatanodeServerBuilder::new(&opts)
            .with_default_grpc_server(&region_server)
            .build()
            .unwrap();

        // Act
        services.start_all().await.unwrap();
        let addr = services.addr(GRPC_SERVER).unwrap();
        let health_check = HealthCheckClient::connect(format!("http://{addr}"))
            .await
            .unwrap()
            .health_check(HealthCheckRequest {})
            .await;
        services.shutdown_all().await.unwrap();

        // Assert
        assert!(health_check.is_ok());
    }

    #[tokio::test]
    async fn test_datanode_server_builder_without_grpc_server_does_not_expose_grpc_address() {
        // Arrange
        let opts = DatanodeOptions::default();
        let mut services = DatanodeServerBuilder::new(&opts).build().unwrap();

        // Act
        services.start_all().await.unwrap();
        let addr = services.addr(GRPC_SERVER);
        services.shutdown_all().await.unwrap();

        // Assert
        assert!(addr.is_none());
    }
}
