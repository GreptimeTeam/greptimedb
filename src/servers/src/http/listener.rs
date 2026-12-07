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

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::serve::Listener;
use common_telemetry::{debug, warn};
use snafu::ResultExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;
use tokio_util::either::Either;

use crate::error::{AddressBindSnafu, Result};
use crate::http::HttpOptions;
#[cfg(test)]
use crate::tls::TlsOption;

// Bound incomplete handshakes without serializing all incoming connections.
const MAX_PENDING_HANDSHAKES: usize = 128;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// HTTP listener using the same TLS enablement policy as the gRPC listener.
pub(crate) struct HttpListener {
    listener: TcpListener,
    acceptor: Option<TlsAcceptor>,
    #[cfg(feature = "enterprise")]
    proxy_protocol: Arc<crate::proxy_protocol::ProxyProtocolOptions>,
    handshakes: JoinSet<io::Result<(HttpIo, SocketAddr)>>,
}

type HttpIo = Either<TcpStream, TlsStream<TcpStream>>;

impl HttpListener {
    /// Loads the server identity before binding, so invalid TLS configuration fails startup.
    pub(crate) async fn bind(addr: SocketAddr, options: &HttpOptions) -> Result<Self> {
        let tls = &options.tls;
        // Match GrpcServerBuilder::with_tls_config: prefer does not enable TLS,
        // and certificate watching is currently unsupported.
        if tls.watch {
            warn!("Certificates watch and reloading for HTTP is NOT supported at the moment");
        }
        let acceptor = if tls.should_force_tls() {
            if let Err(err) = crate::install_default_crypto_provider() {
                warn!("Failed to install default rustls crypto provider: {err}");
            }
            tls.setup()?.map(|mut config| {
                config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
                TlsAcceptor::from(Arc::new(config))
            })
        } else {
            None
        };
        let listener = TcpListener::bind(addr)
            .await
            .context(AddressBindSnafu { addr })?;
        Ok(Self {
            listener,
            acceptor,
            #[cfg(feature = "enterprise")]
            proxy_protocol: Arc::new(options.proxy_protocol.clone()),
            handshakes: JoinSet::new(),
        })
    }
}

impl Listener for HttpListener {
    type Io = HttpIo;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            tokio::select! {
                Some(result) = self.handshakes.join_next(), if !self.handshakes.is_empty() => {
                    match result {
                        Ok(Ok(connection)) => return connection,
                        Ok(Err(err)) => debug!("HTTP connection handshake failed: {err}"),
                        Err(err) => warn!("HTTP handshake task failed: {err}"),
                    }
                }
                (stream, addr) = Listener::accept(&mut self.listener),
                    if self.handshakes.len() < MAX_PENDING_HANDSHAKES => {
                    if let Err(err) = stream.set_nodelay(true) {
                        warn!(err; "Failed to set TCP_NODELAY on incoming HTTP connection");
                    }
                    let direct = self.acceptor.is_none();
                    #[cfg(feature = "enterprise")]
                    let direct = direct && self.proxy_protocol.is_off();
                    if direct {
                        return (Either::Left(stream), addr);
                    }
                    #[cfg(feature = "enterprise")]
                    let proxy_protocol = self.proxy_protocol.clone();
                    let acceptor = self.acceptor.clone();
                    self.handshakes.spawn(async move {
                        #[cfg(feature = "enterprise")]
                        let (stream, addr) = {
                            let mut stream = stream;
                            let addr = proxy_protocol.client_addr(&mut stream, addr).await?;
                            (stream, addr)
                        };
                        let Some(acceptor) = acceptor else { return Ok((Either::Left(stream), addr)) };
                        let stream = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream))
                            .await
                            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "HTTP TLS handshake timed out"))??;
                        Ok((Either::Right(stream), addr))
                    });
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}

#[cfg(test)]
mod tests {
    use axum::extract::ConnectInfo;
    use axum::{Router, routing};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::http::{HttpOptions, HttpServerBuilder};
    use crate::server::Server;
    use crate::tls::TlsMode;

    fn tls_identity() -> (tempfile::TempDir, TlsOption, reqwest::Client) {
        let dir = tempfile::tempdir().unwrap();
        let rcgen::CertifiedKey { cert, key_pair } = rcgen::generate_simple_self_signed(vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
        ])
        .unwrap();
        let cert_pem = cert.pem();
        let cert_path = dir.path().join("server.crt");
        let key_path = dir.path().join("server.key");
        std::fs::write(&cert_path, &cert_pem).unwrap();
        std::fs::write(&key_path, key_pair.serialize_pem()).unwrap();
        let tls = TlsOption {
            mode: TlsMode::Require,
            cert_path: cert_path.to_string_lossy().into_owned(),
            key_path: key_path.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let client = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(cert_pem.as_bytes()).unwrap())
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        (dir, tls, client)
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn proxy_protocol_http_connect_info() {
        let mut server = HttpServerBuilder::new(HttpOptions {
            proxy_protocol: crate::proxy_protocol::ProxyProtocolOptions::Required {
                proxy_networks: vec!["127.0.0.1/32".parse().unwrap()],
            },
            ..Default::default()
        })
        .with_extra_router(Router::new().route(
            "/peer",
            routing::get(
                |ConnectInfo(peer): ConnectInfo<SocketAddr>| async move { peer.to_string() },
            ),
        ))
        .build();
        server.start("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let addr = server.bind_addr().unwrap();
        let _stalled = TcpStream::connect(addr).await.unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"PROXY TCP4 192.0.2.8 10.0.0.1 12345 80\r\nGET /peer HTTP/1.1\r\nHost: example\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(3), client.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.ends_with("192.0.2.8:12345"), "{response}");
        server.shutdown().await.unwrap();
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn proxy_protocol_precedes_tls_only_on_configured_http_port() {
        let (_dir, tls, client) = tls_identity();
        let (mut main, api) = HttpServerBuilder::new(HttpOptions {
            tls,
            enable_api_server: true,
            api_proxy_protocol: crate::proxy_protocol::ProxyProtocolOptions::Required {
                proxy_networks: vec!["127.0.0.1/32".parse().unwrap()],
            },
            ..Default::default()
        })
        .build_servers();
        let mut api = api.unwrap();
        for server in [&mut main, &mut api] {
            server.start("127.0.0.1:0".parse().unwrap()).await.unwrap();
        }
        let url = |addr| format!("https://{addr}/v1/auth/config");
        let main_addr = main.bind_addr().unwrap();
        let api_addr = api.bind_addr().unwrap();
        assert!(
            client
                .get(url(main_addr))
                .send()
                .await
                .unwrap()
                .status()
                .is_success()
        );
        assert!(client.get(url(api_addr)).send().await.is_err());

        // A one-connection TCP load balancer; TLS passes through to GreptimeDB.
        let lb = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lb_addr = lb.local_addr().unwrap();
        let proxy = tokio::spawn(async move {
            let (mut downstream, _) = lb.accept().await.unwrap();
            let mut upstream = TcpStream::connect(api_addr).await.unwrap();
            upstream
                .write_all(b"PROXY TCP4 192.0.2.8 10.0.0.1 12345 443\r\n")
                .await
                .unwrap();
            tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await
        });
        let response = client.get(url(lb_addr)).send().await.unwrap();
        assert!(response.status().is_success());
        assert_eq!(reqwest::Version::HTTP_2, response.version());
        proxy.abort();
        main.shutdown().await.unwrap();
        api.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_http_tls_modes_match_grpc() {
        let (_dir, identity, client) = tls_identity();
        for mode in [
            TlsMode::Disable,
            TlsMode::Prefer,
            TlsMode::Require,
            TlsMode::VerifyCa,
            TlsMode::VerifyFull,
        ] {
            let tls = TlsOption {
                mode,
                ..identity.clone()
            };
            let scheme = if tls.should_force_tls() {
                "https"
            } else {
                "http"
            };
            let mut server = HttpServerBuilder::new(HttpOptions {
                tls,
                ..Default::default()
            })
            .with_extra_router(Router::new().route(
                "/peer",
                routing::get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
                    peer.ip().to_string()
                }),
            ))
            .build();
            server.start("127.0.0.1:0".parse().unwrap()).await.unwrap();
            let addr = server.bind_addr().unwrap();
            let response = client
                .get(format!("{scheme}://{addr}/peer"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::OK, "{mode:?}");
            assert_eq!(response.text().await.unwrap(), "127.0.0.1");
            if scheme == "https" {
                assert!(
                    client
                        .get(format!("http://{addr}/peer"))
                        .send()
                        .await
                        .is_err()
                );
            }
            server.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_http_tls_split_listeners_and_incomplete_handshake() {
        let (_dir, tls, client) = tls_identity();
        let (mut main, api) = HttpServerBuilder::new(HttpOptions {
            tls,
            enable_api_server: true,
            ..Default::default()
        })
        .build_servers();
        let mut api = api.unwrap();
        for server in [&mut main, &mut api] {
            server.start("127.0.0.1:0".parse().unwrap()).await.unwrap();
            let addr = server.bind_addr().unwrap();
            // An incomplete TLS handshake must not block another client's request.
            let mut stalled = TcpStream::connect(addr).await.unwrap();
            stalled.write_all(&[0x16, 0x03]).await.unwrap();
            let response = client
                .get(format!("https://{addr}/v1/auth/config"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::OK);
            assert_eq!(response.version(), reqwest::Version::HTTP_2);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap(),
                serde_json::json!({
                    "auth_required": false, "methods": []
                })
            );
            server.shutdown().await.unwrap();
            // Pending handshakes belong to the listener and are dropped on shutdown.
            let mut buf = [0];
            let result = tokio::time::timeout(Duration::from_secs(5), stalled.read(&mut buf))
                .await
                .unwrap();
            assert!(matches!(result, Ok(0) | Err(_)));
        }
    }

    #[tokio::test]
    async fn test_http_tls_invalid_identity_fails_startup() {
        let (_dir, identity, _client) = tls_identity();
        let mut cases = vec![TlsOption {
            mode: TlsMode::Require,
            ..Default::default()
        }];
        let mut missing_key = identity.clone();
        missing_key.key_path = "/nonexistent/greptimedb-http.key".to_string();
        cases.push(missing_key);
        let mut invalid_cert = identity.clone();
        invalid_cert.cert_path.clone_from(&invalid_cert.key_path);
        cases.push(invalid_cert);
        let mut invalid_key = identity.clone();
        invalid_key.key_path.clone_from(&invalid_key.cert_path);
        cases.push(invalid_key);
        for tls in cases {
            let mut server = HttpServerBuilder::new(HttpOptions {
                tls,
                ..Default::default()
            })
            .build();
            assert!(server.start("127.0.0.1:0".parse().unwrap()).await.is_err());
            assert!(server.bind_addr().is_none());
        }
    }

    #[test]
    fn test_http_tls_configuration_round_trip() {
        let default: HttpOptions = toml::from_str("").unwrap();
        assert_eq!(default.tls, TlsOption::default());
        let opts: HttpOptions = toml::from_str(
            r#"
            [tls]
            mode = "require"
            cert_path = "server.crt"
            key_path = "server.key"
            watch = false
        "#,
        )
        .unwrap();
        assert_eq!(opts.tls.mode, TlsMode::Require);
        assert_eq!(opts.tls.cert_path, "server.crt");
        assert_eq!(opts.tls.key_path, "server.key");
        let round_trip: HttpOptions = toml::from_str(&toml::to_string(&opts).unwrap()).unwrap();
        assert_eq!(round_trip, opts);
    }
}
