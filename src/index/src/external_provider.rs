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
use futures::{AsyncRead, AsyncWrite};

use crate::error::Error;

pub type Writer = Box<dyn AsyncWrite + Unpin + Send>;
pub type Reader = Box<dyn AsyncRead + Unpin + Send>;

/// Trait for managing intermediate files to control memory usage for a particular index.
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait ExternalTempFileProvider: Send + Sync {
    /// Creates and opens a new intermediate file associated with a specific `file_group` for writing.
    /// The implementation should ensure that the file does not already exist.
    ///
    /// - `file_group`: a unique identifier for the group of files
    /// - `file_id`: a unique identifier for the new file
    async fn create(&self, file_group: &str, file_id: &str) -> Result<Writer, Error>;

    /// Retrieves all intermediate files and their associated file identifiers for a specific `file_group`.
    ///
    /// `file_group` is a unique identifier for the group of files.
    async fn read_all(&self, file_group: &str) -> Result<Vec<(String, Reader)>, Error>;
}

#[cfg(test)]
pub(crate) mod tests {
    use std::io::{ErrorKind, Result};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use futures::AsyncWrite;

    /// Like an object-store writer, this cannot flush once its close is in flight.
    #[derive(Default)]
    pub(crate) struct PendingCloseWriter {
        close_polls: usize,
    }

    impl AsyncWrite for PendingCloseWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<Result<usize>> {
            assert_eq!(self.close_polls, 0, "write after close started");
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<()>> {
            assert_eq!(self.close_polls, 0, "flush after close started");
            Poll::Ready(Ok(()))
        }

        fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
            self.close_polls += 1;
            match self.close_polls {
                1 => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                2 => Poll::Ready(Err(ErrorKind::BrokenPipe.into())),
                _ => panic!("close polled after completion"),
            }
        }
    }
}
