use std::path::{Component, Path, PathBuf};

use bytes::Bytes;
use rk_common::fs::write_atomic_durable;
use rk_common::{ErrorCode, RkError, RkResult};

use super::{BoxFuture, RemoteStorageManager};

/// Local/shared-filesystem KIP-405 Remote Storage backend with atomic write-and-rename.
#[derive(Debug, Clone)]
pub struct LocalDirRemoteStorage {
    root: PathBuf,
}

impl LocalDirRemoteStorage {
    pub fn new(root: PathBuf) -> RkResult<Self> {
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    fn object_path(&self, key: &str) -> RkResult<PathBuf> {
        let rel = Path::new(key.trim_start_matches('/'));
        let mut clean = PathBuf::new();
        for comp in rel.components() {
            match comp {
                Component::Normal(part) => clean.push(part),
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(RkError::kafka(
                        ErrorCode::InvalidRequest,
                        format!("invalid tiered storage object key (path traversal): '{key}'"),
                    ));
                }
            }
        }
        if clean.as_os_str().is_empty() {
            return Err(RkError::kafka(
                ErrorCode::InvalidRequest,
                "empty tiered storage object key",
            ));
        }
        Ok(self.root.join(clean))
    }
}

impl RemoteStorageManager for LocalDirRemoteStorage {
    fn upload_segment<'a>(
        &'a self,
        object_key: &'a str,
        data: Bytes,
    ) -> BoxFuture<'a, RkResult<()>> {
        Box::pin(async move {
            let path = self.object_path(object_key)?;
            tokio::task::spawn_blocking(move || -> RkResult<()> {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                write_atomic_durable(&path, &data)?;
                Ok(())
            })
            .await
            .map_err(|e| RkError::Internal(format!("local tiered upload task failed: {e}")))?
        })
    }

    fn fetch_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<Bytes>> {
        Box::pin(async move {
            let path = self.object_path(object_key)?;
            tokio::task::spawn_blocking(move || -> RkResult<Bytes> {
                let bytes = std::fs::read(&path)?;
                Ok(Bytes::from(bytes))
            })
            .await
            .map_err(|e| RkError::Internal(format!("local tiered fetch task failed: {e}")))?
        })
    }

    fn delete_segment<'a>(&'a self, object_key: &'a str) -> BoxFuture<'a, RkResult<()>> {
        Box::pin(async move {
            let path = self.object_path(object_key)?;
            tokio::task::spawn_blocking(move || -> RkResult<()> {
                if path.exists() {
                    std::fs::remove_file(&path)?;
                }
                Ok(())
            })
            .await
            .map_err(|e| RkError::Internal(format!("local tiered delete task failed: {e}")))?
        })
    }

    fn backend_name(&self) -> &'static str {
        "local-dir"
    }
}
