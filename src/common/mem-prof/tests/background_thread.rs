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

#![cfg(target_os = "linux")]

use std::process::Command;

use common_mem_prof::enable_background_threads;
use tikv_jemalloc_ctl::background_thread;

const CHILD_MODE: &str = "BACKGROUND_THREAD_TEST_MODE";

const ENABLED: i32 = 10;
const DISABLED: i32 = 11;
const FAILED_AND_DISABLED: i32 = 12;

/// Each case runs in its own process: jemalloc reads `MALLOC_CONF` once, and the
/// background thread state is global.
#[test]
fn test_enable_background_threads() {
    if let Ok(mode) = std::env::var(CHILD_MODE) {
        run_child(&mode);
    }

    for (malloc_conf, mode, expected) in [
        ("prof:true,prof_active:false", "plain", ENABLED),
        ("max_background_threads:2", "plain", ENABLED),
        ("background_thread:false", "plain", DISABLED),
        ("background_thread:true", "plain", ENABLED),
        ("", "fork", ENABLED),
        ("background_thread:false", "fork", DISABLED),
        ("background_thread:true", "fork", ENABLED),
    ] {
        assert_eq!(
            expected,
            spawn_child(malloc_conf, mode),
            "MALLOC_CONF={malloc_conf:?}, mode={mode}"
        );
    }

    // RLIMIT_NPROC does not apply to root.
    if unsafe { libc::geteuid() } != 0 {
        assert_eq!(FAILED_AND_DISABLED, spawn_child("", "no_new_threads"));
    }
}

fn spawn_child(malloc_conf: &str, mode: &str) -> i32 {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "test_enable_background_threads", "--nocapture"])
        .env("MALLOC_CONF", malloc_conf)
        .env(CHILD_MODE, mode)
        .status()
        .unwrap()
        .code()
        .unwrap()
}

fn run_child(mode: &str) -> ! {
    match mode {
        "fork" => {
            let pid = unsafe { libc::fork() };
            assert!(pid >= 0);
            if pid > 0 {
                let mut status = 0;
                assert_eq!(pid, unsafe { libc::waitpid(pid, &mut status, 0) });
                exit(libc::WEXITSTATUS(status));
            }
        }
        "no_new_threads" => {
            let limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            assert_eq!(0, unsafe { libc::setrlimit(libc::RLIMIT_NPROC, &limit) });
        }
        _ => {}
    }

    let result = enable_background_threads();
    let running = background_thread::read().unwrap();
    exit(match result {
        Ok(true) if running => ENABLED,
        Ok(false) if !running => DISABLED,
        Err(_) if !running => FAILED_AND_DISABLED,
        _ => 1,
    })
}

/// Skips exit handlers, which are not safe to run in a forked child.
fn exit(code: i32) -> ! {
    unsafe { libc::_exit(code) }
}
