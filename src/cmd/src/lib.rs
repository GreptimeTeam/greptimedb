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

#![recursion_limit = "256"]

use async_trait::async_trait;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_mem_prof::activate_heap_profile;
use common_stat::{get_total_cpu_millicores, get_total_memory_bytes};
use common_telemetry::{error, info, warn};

#[cfg(not(feature = "enterprise"))]
use builtin::BuiltinApp;
#[cfg(feature = "enterprise")]
pub use builtin::BuiltinApp;

use crate::error::Result;

pub mod cli;
mod config;
pub mod datanode;
pub mod error;
pub mod flownode;
pub mod frontend;
pub mod metasrv;
pub mod options;
pub mod standalone;
pub mod user;

lazy_static::lazy_static! {
    static ref APP_VERSION: prometheus::IntGaugeVec =
        prometheus::register_int_gauge_vec!("greptime_app_version", "app version", &["version", "short_version", "app"]).unwrap();

    static ref CPU_LIMIT: prometheus::IntGaugeVec =
        prometheus::register_int_gauge_vec!("greptime_cpu_limit_in_millicores", "cpu limit in millicores", &["app"]).unwrap();

    static ref MEMORY_LIMIT: prometheus::IntGaugeVec =
        prometheus::register_int_gauge_vec!("greptime_memory_limit_in_bytes", "memory limit in bytes", &["app"]).unwrap();
}

/// wait for the close signal, for unix platform it's SIGINT or SIGTERM
#[cfg(unix)]
async fn start_wait_for_close_signal() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut sigint = signal(SignalKind::interrupt())?;
    let mut sigterm = signal(SignalKind::terminate())?;

    tokio::select! {
        _ = sigint.recv() => {
            info!("Received SIGINT, shutting down");
        }
        _ = sigterm.recv() => {
            info!("Received SIGTERM, shutting down");
        }
    }

    Ok(())
}

/// wait for the close signal, for non-unix platform it's ctrl-c
#[cfg(not(unix))]
async fn start_wait_for_close_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[async_trait]
pub trait App: Send {
    fn name(&self) -> &str;

    /// A hook for implementor to make something happened before actual startup. Defaults to no-op.
    async fn pre_start(&mut self) -> Result<()> {
        Ok(())
    }

    async fn start(&mut self) -> Result<()>;

    /// Waits the quit signal by default.
    fn wait_signal(&self) -> bool {
        true
    }

    async fn stop(&mut self) -> Result<()>;

    async fn run(&mut self) -> Result<()> {
        info!("Starting app: {}", self.name());

        self.pre_start().await?;

        self.start().await?;

        if self.wait_signal()
            && let Err(e) = start_wait_for_close_signal().await
        {
            error!(e; "Failed to listen for close signal");
            // It's unusual to fail to listen for close signal, maybe there's something unexpected in
            // the underlying system. So we stop the app instead of running nonetheless to let people
            // investigate the issue.
        }

        self.stop().await?;
        info!("Goodbye!");
        Ok(())
    }
}

mod builtin {
    use crate::error::Result;

    /// Statically dispatched lifecycle for commands exposed through [`App`](super::App).
    pub trait BuiltinApp: Send {
        fn name(&self) -> &str;

        /// Runs before startup. Commands without a preparation step can use the default.
        #[cfg(feature = "enterprise")]
        fn pre_start(&mut self) -> impl Future<Output = Result<()>> + Send {
            std::future::ready(Ok(()))
        }

        fn start(&mut self) -> impl Future<Output = Result<()>> + Send;
        fn stop(&mut self) -> impl Future<Output = Result<()>> + Send;
        fn wait_signal(&self) -> bool {
            true
        }
    }
}

#[async_trait]
impl<T: BuiltinApp> App for T {
    fn name(&self) -> &str {
        BuiltinApp::name(self)
    }

    #[cfg(feature = "enterprise")]
    async fn pre_start(&mut self) -> Result<()> {
        BuiltinApp::pre_start(self).await
    }

    async fn start(&mut self) -> Result<()> {
        BuiltinApp::start(self).await
    }

    async fn stop(&mut self) -> Result<()> {
        BuiltinApp::stop(self).await
    }

    fn wait_signal(&self) -> bool {
        BuiltinApp::wait_signal(self)
    }
}

/// Log the versions of the application.
///
/// `version` should be the same as the output of cli "--version";
/// and the `short_version` is the short version of the codes, often consist of git branch and commit.
pub fn log_versions(version: &str, short_version: &str, app: &str) {
    // Report app version as gauge.
    APP_VERSION
        .with_label_values(&[common_version::version(), short_version, app])
        .inc();

    info!("GreptimeDB version: {}", version);
}

pub fn create_resource_limit_metrics(app: &str) {
    let cpu_limit = get_total_cpu_millicores();
    if cpu_limit > 0 {
        info!(
            "GreptimeDB start with cpu limit in millicores: {}",
            cpu_limit
        );
        CPU_LIMIT.with_label_values(&[app]).set(cpu_limit);
    }

    let memory_limit = get_total_memory_bytes();
    if memory_limit > 0 {
        info!(
            "GreptimeDB start with memory limit in bytes: {}",
            memory_limit
        );
        MEMORY_LIMIT.with_label_values(&[app]).set(memory_limit);
    }
}

pub fn maybe_activate_heap_profile(memory_options: &common_options::memory::MemoryOptions) {
    if memory_options.enable_heap_profiling {
        match activate_heap_profile() {
            Ok(()) => {
                info!("Heap profile is active");
            }
            Err(err) => {
                if err.status_code() == StatusCode::Unsupported {
                    info!("Heap profile is not supported");
                } else {
                    warn!(err; "Failed to activate heap profile");
                }
            }
        }
    }
}

#[cfg(all(test, feature = "enterprise"))]
mod tests {
    use crate::{App, BuiltinApp, Result, error};

    #[derive(Default)]
    struct TestApp {
        calls: Vec<&'static str>,
        fail_pre_start: bool,
    }

    impl BuiltinApp for TestApp {
        fn name(&self) -> &str {
            "test"
        }

        async fn pre_start(&mut self) -> Result<()> {
            self.calls.push("pre_start");
            if self.fail_pre_start {
                return error::IllegalConfigSnafu { msg: "pre_start" }.fail();
            }
            Ok(())
        }

        async fn start(&mut self) -> Result<()> {
            self.calls.push("start");
            Ok(())
        }

        fn wait_signal(&self) -> bool {
            false
        }

        async fn stop(&mut self) -> Result<()> {
            self.calls.push("stop");
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_builtin_app_pre_start() {
        let mut command = TestApp::default();
        let app: &mut dyn App = &mut command;
        assert!(!app.wait_signal());
        app.run().await.unwrap();
        assert_eq!(command.calls, ["pre_start", "start", "stop"]);

        let mut command = TestApp {
            fail_pre_start: true,
            ..Default::default()
        };
        let app: &mut dyn App = &mut command;
        assert!(matches!(
            app.run().await,
            Err(error::Error::IllegalConfig { .. })
        ));
        assert_eq!(command.calls, ["pre_start"]);
    }
}
