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

//! Test-only pause point between the staging binding check of a region edit and its
//! writability check.

use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use store_api::storage::RegionId;

/// Bounds both sides of the pause so a failed test cannot wedge a worker thread.
const WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(2);

#[derive(Default)]
struct Flags {
    paused: bool,
    released: bool,
}

struct Pause {
    region_id: RegionId,
    flags: Mutex<Flags>,
    changed: Condvar,
}

static ARMED: Mutex<Option<Arc<Pause>>> = Mutex::new(None);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Arms the pause point for `region_id` and disarms it when dropped.
pub(crate) struct ArmedPause(Arc<Pause>);

impl ArmedPause {
    pub(crate) fn arm(region_id: RegionId) -> Self {
        let pause = Arc::new(Pause {
            region_id,
            flags: Mutex::new(Flags::default()),
            changed: Condvar::new(),
        });
        *lock(&ARMED) = Some(pause.clone());
        Self(pause)
    }

    /// Waits until a worker holds the pause point.
    pub(crate) async fn wait_until_paused(&self) {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            if lock(&self.0.flags).paused {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "no worker reached the staging binding pause point"
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// Lets the paused worker continue.
    pub(crate) fn release(&self) {
        lock(&self.0.flags).released = true;
        self.0.changed.notify_all();
    }
}

impl Drop for ArmedPause {
    fn drop(&mut self) {
        self.release();
        let mut armed = lock(&ARMED);
        if armed
            .as_ref()
            .is_some_and(|pause| Arc::ptr_eq(pause, &self.0))
        {
            *armed = None;
        }
    }
}

/// Blocks a worker that admits a bound edit for the armed region until its test releases it.
pub(crate) fn pause_before_writability_check(region_id: RegionId) {
    let pause = {
        let armed = lock(&ARMED);
        match armed.as_ref() {
            Some(pause) if pause.region_id == region_id => pause.clone(),
            _ => return,
        }
    };

    let deadline = Instant::now() + WAIT_TIMEOUT;
    let mut flags = lock(&pause.flags);
    flags.paused = true;
    pause.changed.notify_all();
    while !flags.released {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        flags = pause
            .changed
            .wait_timeout(flags, remaining.min(POLL))
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .0;
    }
}
