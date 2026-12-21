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

use async_trait::async_trait;
use cli::Tool;
use cmd::App;
use cmd::cli::Instance;
use common_error::ext::BoxedError;

#[cfg(feature = "enterprise")]
mod builtin_app;

struct UnexpectedTool;

#[async_trait]
impl Tool for UnexpectedTool {
    async fn do_work(&self) -> Result<(), BoxedError> {
        panic!("pre_start must not execute the CLI tool")
    }
}

#[tokio::test]
async fn test_cli_default_pre_start() {
    let mut command = Instance::new(Box::new(UnexpectedTool), vec![]);
    command.pre_start().await.unwrap();
    assert!(!command.wait_signal());
}
