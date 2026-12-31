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

use cmd::error::{self, Result};
use cmd::{App, BuiltinApp};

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
