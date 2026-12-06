//! Lock-free hot-path metadata snapshot publisher backed by `ArcSwap`.

use std::sync::Arc;

use arc_swap::ArcSwap;
use tokio::sync::watch;

use crate::model::ClusterMetadata;

/// Lock-free hot-path metadata snapshot publisher backed by `ArcSwap`.
#[derive(Debug)]
pub struct MetadataCache {
    inner: ArcSwap<ClusterMetadata>,
    version_tx: watch::Sender<u64>,
}

impl MetadataCache {
    pub fn new(initial: ClusterMetadata) -> Arc<Self> {
        let ver = initial.metadata_version;
        let (version_tx, _) = watch::channel(ver);
        Arc::new(Self {
            inner: ArcSwap::from_pointee(initial),
            version_tx,
        })
    }

    pub fn load(&self) -> Arc<ClusterMetadata> {
        self.inner.load_full()
    }

    pub fn publish(&self, next: ClusterMetadata) {
        let ver = next.metadata_version;
        self.inner.store(Arc::new(next));
        let _ = self.version_tx.send(ver);
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.version_tx.subscribe()
    }
}
