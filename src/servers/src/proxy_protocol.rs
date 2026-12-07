// Copyright 2023-2026 GrepTime Inc.
//
// This file is part of the GreptimeDB Enterprise Edition and is licensed under
// the GreptimeDB Enterprise License. You may not use this file except in
// compliance with that license. A copy of the license is available at the root
// of this repository in the file LICENSE-ENTERPRISE.
//
// Unless required by applicable law or agreed to in writing, this software is
// distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied.

//! Listener-side HAProxy PROXY protocol. Never detect PROXY on a direct listener.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::{Stream, StreamExt};
use ipnet::IpNet;
use ppp::{v1, v2};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tonic::transport::server::{Connected, TcpConnectInfo, TcpIncoming};

/// Trust policy for one listener. No configured policy means native traffic only.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProxyProtocolOptions {
    #[default]
    Off,
    Required {
        /// Networks of immediate TCP peers authorized to supply connection metadata.
        #[serde(deserialize_with = "nonempty_networks")]
        proxy_networks: Vec<IpNet>,
    },
}

fn nonempty_networks<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<IpNet>, D::Error> {
    let networks = Vec::<IpNet>::deserialize(de)?;
    if networks.is_empty() {
        Err(serde::de::Error::custom(
            "required PROXY protocol needs a nonempty proxy_networks",
        ))
    } else {
        Ok(networks)
    }
}

impl ProxyProtocolOptions {
    /// Whether this listener uses the native wire protocol directly.
    pub fn is_off(&self) -> bool {
        matches!(self, Self::Off)
    }

    pub(crate) async fn client_addr(
        &self,
        stream: &mut TcpStream,
        peer: SocketAddr,
    ) -> io::Result<SocketAddr> {
        let Self::Required { proxy_networks } = self else {
            return Ok(peer);
        };
        let peer_ip = peer.ip().to_canonical();
        if !proxy_networks.iter().any(|net| net.contains(&peer_ip)) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "untrusted PROXY protocol peer",
            ));
        }
        let forwarded =
            tokio::time::timeout(Duration::from_secs(10), read_header(stream)).await??;
        common_telemetry::debug!(%peer, ?forwarded, "Accepted PROXY protocol connection");
        Ok(forwarded.unwrap_or(peer))
    }
}

fn invalid(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

// Restrict reads to the header: TLS ClientHello or the first request may already
// be queued on this socket. The v1 line and v2 length field bound allocations.
async fn read_header(stream: &mut TcpStream) -> io::Result<Option<SocketAddr>> {
    match stream.read_u8().await? {
        b'P' => read_v1(stream).await,
        b'\r' => read_v2(stream).await,
        _ => Err(invalid("missing PROXY protocol signature")),
    }
}

async fn read_v1(stream: &mut TcpStream) -> io::Result<Option<SocketAddr>> {
    let mut line = [0; 107]; // Maximum v1 length including CRLF.
    line[0] = b'P';
    let mut used = 1;
    while used < line.len() {
        let n = stream.peek(&mut line[used..]).await?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let newline = line[used..used + n].iter().position(|&b| b == b'\n');
        let end = used + newline.map_or(n, |i| i + 1);
        stream.read_exact(&mut line[used..end]).await?;
        used = end;
        if newline.is_some() {
            let text = line[..used]
                .strip_suffix(b"\r\n")
                .ok_or_else(|| invalid("missing PROXY v1 CRLF"))?;
            if !text.iter().all(|&b| b.is_ascii_graphic() || b == b' ') {
                return Err(invalid("invalid PROXY v1 character"));
            }
            let header = v1::Header::try_from(&line[..used]).map_err(invalid)?;
            return Ok(match header.addresses {
                v1::Addresses::Tcp4(a) => Some((a.source_address, a.source_port).into()),
                v1::Addresses::Tcp6(a) => Some((a.source_address, a.source_port).into()),
                v1::Addresses::Unknown => None,
            });
        }
    }
    Err(invalid("overlong PROXY v1 header"))
}

async fn read_v2(stream: &mut TcpStream) -> io::Result<Option<SocketAddr>> {
    const FIXED_HEADER_LEN: usize = 16;
    let mut header = vec![b'\r'; FIXED_HEADER_LEN];
    stream.read_exact(&mut header[1..]).await?;
    if !header.starts_with(v2::PROTOCOL_PREFIX) || !matches!(header[12], 0x20 | 0x21) {
        return Err(invalid("invalid PROXY v2 signature or command"));
    }
    let len = u16::from_be_bytes([header[14], header[15]]) as usize;
    header.resize(FIXED_HEADER_LEN + len, 0);
    stream.read_exact(&mut header[FIXED_HEADER_LEN..]).await?;
    // LOCAL carries no forwarded endpoint, regardless of its address bytes.
    if header[12] == 0x20 {
        return Ok(None);
    }
    let header = v2::Header::try_from(header.as_slice()).map_err(invalid)?;
    for tlv in header.tlvs() {
        tlv.map_err(invalid)?;
    }
    match (header.protocol, header.addresses) {
        (v2::Protocol::Stream, v2::Addresses::IPv4(a)) => {
            Ok(Some((a.source_address, a.source_port).into()))
        }
        (v2::Protocol::Stream, v2::Addresses::IPv6(a)) => {
            Ok(Some((a.source_address, a.source_port).into()))
        }
        (v2::Protocol::Unspecified, v2::Addresses::Unspecified) => Ok(None),
        _ => Err(invalid(
            "unsupported PROXY v2 TCP address family or transport",
        )),
    }
}

/// Run bounded, independent header reads before handing streams to tonic (and TLS).
/// Rejected handshakes are connection failures, not listener failures.
pub(crate) fn grpc_incoming(
    incoming: TcpIncoming,
    options: &ProxyProtocolOptions,
) -> impl Stream<Item = io::Result<GrpcStream>> {
    incoming
        .map(move |stream| async move {
            let mut stream = stream?;
            let peer = stream.peer_addr()?;
            let addr = options.client_addr(&mut stream, peer).await?;
            Ok(GrpcStream { stream, addr })
        })
        .buffer_unordered(128)
}

/// Keep tonic's standard TCP connect-info type so `Request::remote_addr()` also works over TLS.
pub(crate) struct GrpcStream {
    stream: TcpStream,
    addr: SocketAddr,
}

impl Connected for GrpcStream {
    type ConnectInfo = TcpConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        TcpConnectInfo {
            remote_addr: Some(self.addr),
            ..self.stream.connect_info()
        }
    }
}

impl AsyncRead for GrpcStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}
impl AsyncWrite for GrpcStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use super::*;

    fn trusted() -> ProxyProtocolOptions {
        ProxyProtocolOptions::Required {
            proxy_networks: vec!["127.0.0.1/32".parse().unwrap()],
        }
    }

    async fn sockets() -> (TcpStream, TcpStream, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        (client, server, peer)
    }

    #[test]
    fn require_explicit_valid_networks() {
        for config in [
            "mode = 'required'",
            "mode = 'required'\nproxy_networks = []",
            "mode = 'required'\nproxy_networks = ['bad']",
        ] {
            assert!(toml::from_str::<ProxyProtocolOptions>(config).is_err());
        }
        assert_eq!(
            trusted(),
            toml::from_str(&toml::to_string(&trusted()).unwrap()).unwrap()
        );
    }

    #[tokio::test]
    async fn preserves_payload_and_resolves_or_falls_back_to_peer() {
        let v2 = b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\x0c\xc0\x00\x02\x08\x0a\0\0\x01\x01\xbb\0\x50";
        let tcp6 = hex::decode(
            include_str!("../../../tests/compatibility/wire/proxy_protocol/tcp6-v2.hex").trim(),
        )
        .unwrap();
        for (header, source) in [
            (
                &b"PROXY TCP4 192.0.2.8 10.0.0.1 443 80\r\n"[..],
                Some("192.0.2.8:443"),
            ),
            (
                &b"PROXY TCP6 2001:db8::8 ::1 443 80\r\n"[..],
                Some("[2001:db8::8]:443"),
            ),
            (&v2[..], Some("192.0.2.8:443")),
            (&tcp6[..], Some("[2001:db8::8]:443")),
            (&b"PROXY UNKNOWN\r\n"[..], None),
            (&b"\r\n\r\n\0\r\nQUIT\n\x20\0\0\x03abc"[..], None),
        ] {
            let (mut client, mut server, peer) = sockets().await;
            client
                .write_all(&[header, b"payload"].concat())
                .await
                .unwrap();
            assert_eq!(
                source.map_or(peer, |s| s.parse().unwrap()),
                trusted().client_addr(&mut server, peer).await.unwrap()
            );
            let mut payload = [0; 7];
            server.read_exact(&mut payload).await.unwrap();
            assert_eq!(b"payload", &payload);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rejects_untrusted_incomplete_or_invalid_headers() {
        let (mut client, mut server, peer) = sockets().await;
        let other = ProxyProtocolOptions::Required {
            proxy_networks: vec!["192.0.2.0/24".parse().unwrap()],
        };
        assert_eq!(
            io::ErrorKind::PermissionDenied,
            other
                .client_addr(&mut server, peer)
                .await
                .unwrap_err()
                .kind()
        );
        client.write_all(b"PROXY ").await.unwrap();
        assert_eq!(
            io::ErrorKind::TimedOut,
            trusted()
                .client_addr(&mut server, peer)
                .await
                .unwrap_err()
                .kind()
        );
        tokio::time::resume();
        for bad in [
            &b"GET / HTTP/1.1\r\n"[..],
            b"PROXY TCP4 bad ::1 1 2\r\n",
            b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\0",
        ] {
            let (mut client, mut server, peer) = sockets().await;
            client.write_all(bad).await.unwrap();
            client.shutdown().await.unwrap();
            assert_eq!(
                io::ErrorKind::InvalidData,
                trusted()
                    .client_addr(&mut server, peer)
                    .await
                    .unwrap_err()
                    .kind()
            );
        }
    }

    #[tokio::test]
    async fn grpc_remote_addr_uses_forwarded_endpoint() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        client
            .write_all(b"PROXY TCP4 192.0.2.8 10.0.0.1 443 80\r\n")
            .await
            .unwrap();
        let options = trusted();
        let stream = grpc_incoming(listener.into(), &options)
            .next()
            .await
            .unwrap()
            .unwrap();
        let mut request = tonic::Request::new(());
        request.extensions_mut().insert(stream.connect_info());
        assert_eq!(
            Some("192.0.2.8:443".parse().unwrap()),
            request.remote_addr()
        );
    }
}
