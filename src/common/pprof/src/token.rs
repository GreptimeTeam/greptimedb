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

//! Linux x86-64 executable TLS ABI: a single aligned word; zero means unbound.
//! Rust's thread_local! does not promise a stable ELF name or layout.
use std::arch::{asm, global_asm};

global_asm!(
    ".pushsection .tbss,\"awT\",@nobits",
    ".balign 8",
    ".globl greptime_query_id_v1",
    ".type greptime_query_id_v1,@tls_object",
    "greptime_query_id_v1: .zero 8",
    ".size greptime_query_id_v1,8",
    ".popsection",
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Token(pub u64);

impl Token {
    #[inline]
    pub fn current() -> Self {
        let value: u64;
        // SAFETY: local-exec TLS relocation selects this thread's initialized
        // 8-byte slot. The slot is never accessed through a Rust reference.
        unsafe {
            asm!("mov {}, qword ptr fs:[greptime_query_id_v1@TPOFF]", out(reg) value, options(nostack, preserves_flags));
        }
        Self(value)
    }

    #[inline]
    fn set(self) {
        // SAFETY: same slot as current(). A single aligned store publishes the
        // whole token. Do not mark the asm pure/nomem: observers sample mid-poll.
        unsafe {
            asm!("mov qword ptr fs:[greptime_query_id_v1@TPOFF], {}", in(reg) self.0, options(nostack, preserves_flags));
        }
    }

    #[inline]
    pub fn enter<T>(self, f: impl FnOnce() -> T) -> T {
        struct Restore(Token);
        impl Drop for Restore {
            #[inline]
            fn drop(&mut self) {
                self.0.set();
            }
        }
        let _restore = Restore(Self::current());
        self.set();
        f()
    }
}
