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

use std::any::Any;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common_runtime::Runtime;
use common_telemetry::{error, info, warn};
use futures::future::{AbortHandle, AbortRegistration, Abortable, try_join_all};
use snafu::{ResultExt, ensure};
use strum::Display;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;

use crate::error::{self, Result};

pub type AbortableStream = Abortable<TcpListenerStream>;

/// How long a server's shutdown waits for its in-flight requests. A draining
/// datanode refuses new requests while its regions stay open, and the frontend's
/// default write retries back off for about 10.5s in total, so a long query must not
/// hold the restart for most of that. Client-held streams, such as gRPC streaming
/// inserts or Flight `DoPut`, do not end on their own either.
const SERVER_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Waits for a serving task that has been signalled to shut down gracefully, so
/// the requests it is still handling finish before the regions behind them close.
pub async fn drain_serve_task(name: &str, task: JoinHandle<()>) {
    match tokio::time::timeout(SERVER_DRAIN_TIMEOUT, task).await {
        Ok(Ok(())) => info!("{name} server finished its in-flight requests"),
        Ok(Err(e)) => error!("{name} server task failed during shutdown: {e:?}"),
        Err(_) => warn!(
            "{name} server did not finish its in-flight requests within {SERVER_DRAIN_TIMEOUT:?}"
        ),
    }
}

pub type ServerHandler = (Box<dyn Server>, SocketAddr);

/// [ServerHandlers] is used to manage the lifecycle of all the services like http or grpc in the GreptimeDB server.
#[derive(Clone, Display)]
pub enum ServerHandlers {
    Init(Arc<std::sync::Mutex<HashMap<String, ServerHandler>>>),
    Started(Arc<HashMap<String, Box<dyn Server>>>),
}

impl Debug for ServerHandlers {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "ServerHandlers::{}", self)
    }
}

impl Default for ServerHandlers {
    fn default() -> Self {
        Self::Init(Arc::new(std::sync::Mutex::new(HashMap::new())))
    }
}

impl ServerHandlers {
    /// Inserts a [ServerHandler] **before** the [ServerHandlers] is started.
    pub fn insert(&self, handler: ServerHandler) {
        // Inserts more to ServerHandlers while it is not in the initialization state
        // is considered a bug.
        assert!(
            matches!(self, ServerHandlers::Init(_)),
            "unexpected: insert when `ServerHandlers` is not during initialization"
        );
        let ServerHandlers::Init(handlers) = self else {
            unreachable!("guarded by the assertion above");
        };
        let mut handlers = handlers.lock().unwrap();
        handlers.insert(handler.0.name().to_string(), handler);
    }

    /// Finds the __actual__ bound address of the service by its name.
    ///
    /// This is useful in testing. We can configure the service to bind to port 0 first, then start
    /// the server to get the real bound port number. This way we avoid doing careful assignment of
    /// the port number to the service in the test.
    ///
    /// Note that the address is only retrievable after the [ServerHandlers] is started (the
    /// `start_all` method is called successfully). Otherwise you may find the address still be
    /// `None` even if you are certain the server was inserted before.
    pub fn addr(&self, name: &str) -> Option<SocketAddr> {
        let ServerHandlers::Started(handlers) = self else {
            return None;
        };
        handlers.get(name).and_then(|x| x.bind_addr())
    }

    /// Starts all the managed services. It will block until all the services are started.
    /// And it will set the actual bound address to the service.
    pub async fn start_all(&mut self) -> Result<()> {
        let ServerHandlers::Init(handlers) = self else {
            // If already started, do nothing.
            return Ok(());
        };

        let mut handlers = {
            let mut handlers = handlers.lock().unwrap();
            std::mem::take(&mut *handlers)
        };

        try_join_all(handlers.values_mut().map(|(server, addr)| async move {
            server.start(*addr).await?;
            info!("Server {} is started", server.name());
            Ok::<(), error::Error>(())
        }))
        .await?;

        let handlers = handlers
            .into_iter()
            .map(|(k, v)| (k, v.0))
            .collect::<HashMap<_, _>>();
        *self = ServerHandlers::Started(Arc::new(handlers));
        Ok(())
    }

    /// Shutdown all the managed services. It will block until all the services are shutdown.
    pub async fn shutdown_all(&mut self) -> Result<()> {
        let ServerHandlers::Started(handlers) = self else {
            // If not started, do nothing.
            return Ok(());
        };

        let handlers = std::mem::take(handlers);
        try_join_all(handlers.values().map(|server| async move {
            server.shutdown().await?;
            info!("Service {} is shutdown!", server.name());
            Ok::<(), error::Error>(())
        }))
        .await?;
        Ok(())
    }
}

#[async_trait]
pub trait Server: Send + Sync {
    /// Shutdown the server gracefully.
    async fn shutdown(&self) -> Result<()>;

    /// Starts the server and binds on `listening`.
    ///
    /// Caller should ensure `start()` is only invoked once.
    async fn start(&mut self, listening: SocketAddr) -> Result<()>;

    fn name(&self) -> &str;

    /// Finds the actual bind address of this server.
    /// If not found (returns `None`), maybe it's not started yet, or just don't have it.
    fn bind_addr(&self) -> Option<SocketAddr> {
        None
    }

    fn as_any(&self) -> &dyn Any;
}

struct AcceptTask {
    // `abort_handle` and `abort_registration` are used in pairs in shutting down the server.
    // They work like sender and receiver for aborting stream. When the server is shutting down,
    // calling `abort_handle.abort()` will "notify" `abort_registration` to stop emitting new
    // elements in the stream.
    abort_handle: AbortHandle,
    abort_registration: Option<AbortRegistration>,

    // A handle holding the TCP accepting task.
    join_handle: Option<JoinHandle<()>>,
}

impl AcceptTask {
    async fn shutdown(&mut self, name: &str) -> Result<()> {
        match self.join_handle.take() {
            Some(join_handle) => {
                self.abort_handle.abort();

                if let Err(error) = join_handle.await {
                    // Couldn't use `error!(e; xxx)` because JoinError doesn't implement ErrorExt.
                    error!(
                        "Unexpected error during shutdown {} server, error: {:?}",
                        name, error
                    );
                } else {
                    info!("{name} server is shutdown.");
                }
                Ok(())
            }
            None => error::InternalSnafu {
                err_msg: format!("{name} server is not started."),
            }
            .fail()?,
        }
    }

    async fn bind(
        &mut self,
        addr: SocketAddr,
        name: &str,
        keep_alive_secs: u64,
    ) -> Result<(Abortable<TcpListenerStream>, SocketAddr)> {
        match self.abort_registration.take() {
            Some(registration) => {
                let listener =
                    tokio::net::TcpListener::bind(addr)
                        .await
                        .context(error::TokioIoSnafu {
                            err_msg: format!("{name} failed to bind addr {addr}"),
                        })?;
                // get actually bond addr in case input addr use port 0
                let addr = listener.local_addr()?;
                info!("{name} server started at {addr}");

                // set keep-alive
                if keep_alive_secs > 0 {
                    let socket_ref = socket2::SockRef::from(&listener);
                    let keep_alive = socket2::TcpKeepalive::new()
                        .with_time(std::time::Duration::from_secs(keep_alive_secs))
                        .with_interval(std::time::Duration::from_secs(keep_alive_secs));
                    socket_ref.set_tcp_keepalive(&keep_alive)?;
                }

                let stream = TcpListenerStream::new(listener);
                let stream = Abortable::new(stream, registration);
                Ok((stream, addr))
            }
            None => error::InternalSnafu {
                err_msg: format!("{name} server has been started."),
            }
            .fail()?,
        }
    }

    fn start_with(&mut self, join_handle: JoinHandle<()>, name: &str) -> Result<()> {
        ensure!(
            self.join_handle.is_none(),
            error::InternalSnafu {
                err_msg: format!("{name} server has been started."),
            }
        );
        let _handle = self.join_handle.get_or_insert(join_handle);
        Ok(())
    }
}

pub struct BaseTcpServer {
    name: String,
    accept_task: Mutex<AcceptTask>,
    io_runtime: Runtime,
}

impl BaseTcpServer {
    pub fn create_server(name: impl Into<String>, io_runtime: Runtime) -> Self {
        let (abort_handle, registration) = AbortHandle::new_pair();
        Self {
            name: name.into(),
            accept_task: Mutex::new(AcceptTask {
                abort_handle,
                abort_registration: Some(registration),
                join_handle: None,
            }),
            io_runtime,
        }
    }

    pub async fn shutdown(&self) -> Result<()> {
        let mut task = self.accept_task.lock().await;
        task.shutdown(&self.name).await
    }

    /// Bind the server to the given address and set the keep-alive time.
    ///
    /// If `keep_alive_secs` is 0, the keep-alive will not be set.
    pub async fn bind(
        &self,
        addr: SocketAddr,
        keep_alive_secs: u64,
    ) -> Result<(Abortable<TcpListenerStream>, SocketAddr)> {
        let mut task = self.accept_task.lock().await;
        task.bind(addr, &self.name, keep_alive_secs).await
    }

    pub async fn start_with(&self, join_handle: JoinHandle<()>) -> Result<()> {
        let mut task = self.accept_task.lock().await;
        task.start_with(join_handle, &self.name)
    }

    pub fn io_runtime(&self) -> Runtime {
        self.io_runtime.clone()
    }
}
