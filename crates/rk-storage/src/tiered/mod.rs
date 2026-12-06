mod local;
mod s3;
mod sigv4;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use rk_common::{RkError, RkResult};
use rk_config::{TieredBackendKind, TieredStorageConfig};

pub use local::LocalDirRemoteStorage;
pub use s3::S3RemoteStorage;
pub use sigv4::compute_sigv4_authorization;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// KIP-405 pluggable Remote Storage Manager for offloading and retrieving sealed Kafka log segments.
pub trait RemoteStorageManager: Send + Sync + std::fmt::Debug {
    fn upload_segment<'a>(
        &'a self,
        object_key: &'a str,
        data: Bytes,
    ) -> BoxFuture<'a, RkResult<()>>;
    fn fetch_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<Bytes>>;
    fn delete_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<()>>;
    fn backend_name(&self) -> &'static str;
}

/// Builds a configured RemoteStorageManager backend (LocalDir or native S3 SigV4).
pub fn build_remote_storage(
    cfg: &TieredStorageConfig,
    ca_cert_path: Option<&Path>,
) -> RkResult<Option<Arc<dyn RemoteStorageManager>>> {
    if !cfg.enabled {
        return Ok(None);
    }
    match cfg.backend {
        TieredBackendKind::LocalDir => {
            let root = cfg
                .local_dir
                .clone()
                .unwrap_or_else(|| PathBuf::from("./tiered-storage"));
            Ok(Some(Arc::new(LocalDirRemoteStorage::new(root)?)))
        }
        TieredBackendKind::S3 => {
            let endpoint = cfg.s3_endpoint.clone().ok_or_else(|| {
                RkError::Config("tiered_storage.s3_endpoint required for S3 backend".into())
            })?;
            let access_key = cfg.s3_access_key.clone().unwrap_or_default();
            let secret_key = cfg.s3_secret_key.clone().unwrap_or_default();
            Ok(Some(Arc::new(S3RemoteStorage::new(
                endpoint,
                cfg.s3_bucket.clone(),
                cfg.s3_region.clone(),
                access_key,
                secret_key,
                ca_cert_path.map(Path::to_path_buf),
            )?)))
        }
    }
}
