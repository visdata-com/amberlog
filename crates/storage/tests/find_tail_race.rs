//! 找链尾与提交并发：查询探测到「下一个快照不存在」之后、判定 manifest 不可读情形 (c) 之前，本进程的提交恰好完成，
//! 不得误判为快照丢失（REQ-AMB-STO-HOT-LAYOUT 的 (c) 只比较找链尾之前已知的最大编号）。误判会停用整个数据集，
//! 写入与查询都回 500 直到重启。不对应块场景的回归测试；只用 `file://` 后端。

mod common;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use amberlog_storage::chain::{ChainReader, SnapshotId};
use amberlog_storage::gate::DatasetState;
use amberlog_storage::layout;
use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use tokio::sync::Notify;

use common::*;

/// `armed` 之后第一次探测 `path` 得到不存在时，把应答扣住到 `release`；其余请求照常转发。
#[derive(Debug)]
struct HoldMissing {
    inner: Arc<dyn ObjectStore>,
    path: Path,
    armed: Arc<AtomicBool>,
    held: Arc<Notify>,
    release: Arc<Notify>,
}

impl fmt::Display for HoldMissing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HoldMissing({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for HoldMissing {
    async fn put_opts(&self, p: &Path, b: PutPayload, o: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(p, b, o).await
    }

    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }

    async fn get_opts(&self, p: &Path, o: GetOptions) -> Result<GetResult> {
        let head = o.head;
        let r = self.inner.get_opts(p, o).await;
        if head
            && *p == self.path
            && matches!(r, Err(object_store::Error::NotFound { .. }))
            && self.armed.swap(false, Ordering::SeqCst)
        {
            self.held.notify_one();
            self.release.notified().await;
        }
        r
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

#[tokio::test]
async fn find_tail_concurrent_commit_keeps_dataset_enabled() {
    let b = file_backend();
    let d = app();
    // 1 号（创世）与 2 号快照已在；找链尾将探测 3 号
    let next = SnapshotId(3);
    let armed = Arc::new(AtomicBool::new(false));
    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut store = b.store.clone();
    store.inner = Arc::new(HoldMissing {
        inner: Arc::clone(&b.store.inner),
        path: b.store.object_path(&d, &layout::snapshot_path(next)),
        armed: Arc::clone(&armed),
        held: Arc::clone(&held),
        release: Arc::clone(&release),
    });
    let c = committer(&store, 8);
    c.committer.ensure_dataset(&d).await;
    c.committer
        .commit(&d, &request(data_files(&[H10], 1)))
        .await
        .unwrap();

    armed.store(true, Ordering::SeqCst);
    let chain = Arc::clone(&c.chain);
    let ds = d.clone();
    let query = tokio::spawn(async move { chain.current(&ds).await });
    held.notified().await;
    // 查询已得知 3 号不存在，应答还没交回：此时本进程提交 3 号
    let done = c
        .committer
        .commit(&d, &request(data_files(&[H10 + 1], 2)))
        .await
        .unwrap();
    assert_eq!(done, next);
    release.notify_one();

    let got = query.await.unwrap();
    assert_eq!(c.gates.state(&d), DatasetState::Normal, "{got:?}");
    assert!(
        got.as_ref()
            .is_ok_and(|t| *t == Some(SnapshotId(2)) || *t == Some(next)),
        "{got:?}"
    );
}
