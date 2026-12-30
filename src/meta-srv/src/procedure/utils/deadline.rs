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

use std::time::Duration;

use snafu::OptionExt;
use tokio::time::Instant;

use crate::error::{self, Result};

/// Time left within one attempt, including work done before sending an instruction.
pub struct Deadline {
    start: Instant,
    timeout: Duration,
}

impl Deadline {
    /// Uses the caller's start time so preparation is charged to the same attempt.
    pub fn new(start: Instant, timeout: Duration) -> Self {
        Self { start, timeout }
    }

    /// Returns the time available for cleanup, which can be zero.
    pub fn remaining(&self) -> Duration {
        self.timeout.saturating_sub(self.start.elapsed())
    }

    /// Requires a positive budget before starting another operation.
    pub fn remaining_for(&self, operation: &'static str) -> Result<Duration> {
        let remaining = self.remaining();
        (!remaining.is_zero())
            .then_some(remaining)
            .context(error::ExceededDeadlineSnafu { operation })
    }
}
