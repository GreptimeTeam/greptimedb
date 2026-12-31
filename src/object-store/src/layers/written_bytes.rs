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

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use opendal::raw::{
    Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore, OpStat,
    OpWrite, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat, Service, ServiceInfo, Servicer,
    oio,
};
use opendal::{Buffer, BytesRange, Capability, Hints, Metadata, OperationContext, Result};

/// Adds the bytes each writer accepts to a shared counter, without extra requests.
#[derive(Debug, Clone)]
pub struct WrittenBytesLayer {
    written: Arc<AtomicU64>,
}

impl WrittenBytesLayer {
    /// Creates a layer that adds written bytes to `written`.
    pub fn new(written: Arc<AtomicU64>) -> Self {
        Self { written }
    }
}

impl Layer for WrittenBytesLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(WrittenBytesService {
            inner,
            written: self.written.clone(),
        })
    }
}

#[derive(Debug)]
struct WrittenBytesService {
    inner: Servicer,
    written: Arc<AtomicU64>,
}

impl Service for WrittenBytesService {
    type Reader = oio::Reader;
    type Writer = WrittenBytesWriter;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        self.inner.read(ctx, path, args)
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        Ok(WrittenBytesWriter {
            inner: self.inner.write(ctx, path, args)?,
            written: self.written.clone(),
        })
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

struct WrittenBytesWriter {
    inner: oio::Writer,
    written: Arc<AtomicU64>,
}

impl oio::Write for WrittenBytesWriter {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let len = bs.len() as u64;
        self.inner.write(bs).await?;
        self.written.fetch_add(len, Ordering::Relaxed);
        Ok(())
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        let len = range.size().unwrap_or_default();
        self.inner.copy_from(path, args, range).await?;
        self.written.fetch_add(len, Ordering::Relaxed);
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.inner.close().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ObjectStore;
    use crate::services::Memory;

    #[tokio::test]
    async fn counts_bytes_written_through_writers() {
        let written = Arc::new(AtomicU64::new(0));
        let store = ObjectStore::new(Memory::default())
            .unwrap()
            .layer(WrittenBytesLayer::new(written.clone()));

        store.write("a", vec![1u8; 10]).await.unwrap();
        let mut writer = store.writer_with("b").chunk(4).await.unwrap();
        writer.write(vec![2u8; 7]).await.unwrap();
        writer.write(vec![3u8; 6]).await.unwrap();
        writer.close().await.unwrap();

        let stored = store.stat("a").await.unwrap().content_length()
            + store.stat("b").await.unwrap().content_length();
        assert_eq!(stored, 23);
        assert_eq!(written.load(Ordering::Relaxed), stored);
    }
}
