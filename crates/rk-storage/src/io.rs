use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use rk_common::{RkError, RkResult};

/// Descriptor for zero-copy `sendfile()` transfer on Linux plain-TCP Fetch paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSlice {
    pub path: PathBuf,
    pub file_offset: u64,
    pub len: u64,
}

/// Pluggable storage I/O abstraction supporting POSIX, Linux zero-copy/io_uring, and fault injection.
pub trait StorageIo: Send + Sync + std::fmt::Debug {
    fn create_dir_all(&self, path: &Path) -> RkResult<()>;
    fn append_vectored(&self, path: &Path, chunks: &[&[u8]]) -> RkResult<u64>;
    fn write_all_overwrite(&self, path: &Path, data: &[u8]) -> RkResult<()>;
    fn read_at(&self, path: &Path, offset: u64, len: usize) -> RkResult<Vec<u8>>;
    fn read_all(&self, path: &Path) -> RkResult<Vec<u8>>;
    fn file_len(&self, path: &Path) -> RkResult<u64>;
    fn sync_file(&self, path: &Path) -> RkResult<()>;
    fn truncate(&self, path: &Path, len: u64) -> RkResult<()>;
    fn rename(&self, from: &Path, to: &Path) -> RkResult<()>;
    fn remove_file(&self, path: &Path) -> RkResult<()>;
    fn exists(&self, path: &Path) -> bool;
}

/// Portable high-performance POSIX file I/O backend (macOS & Linux).
#[derive(Debug, Default, Clone, Copy)]
pub struct PosixIo;

impl StorageIo for PosixIo {
    fn create_dir_all(&self, path: &Path) -> RkResult<()> {
        std::fs::create_dir_all(path)?;
        Ok(())
    }

    fn append_vectored(&self, path: &Path, chunks: &[&[u8]]) -> RkResult<u64> {
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        let start_pos = file.metadata()?.len();
        for chunk in chunks {
            file.write_all(chunk)?;
        }
        Ok(start_pos)
    }

    fn write_all_overwrite(&self, path: &Path, data: &[u8]) -> RkResult<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        file.write_all(data)?;
        file.sync_data()?;
        Ok(())
    }

    fn read_at(&self, path: &Path, offset: u64, len: usize) -> RkResult<Vec<u8>> {
        let mut file = File::open(path)?;
        let file_len = file.metadata()?.len();
        if offset >= file_len {
            return Ok(Vec::new());
        }
        let readable = ((file_len - offset) as usize).min(len);
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; readable];
        file.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn read_all(&self, path: &Path) -> RkResult<Vec<u8>> {
        Ok(std::fs::read(path)?)
    }

    fn file_len(&self, path: &Path) -> RkResult<u64> {
        Ok(std::fs::metadata(path)?.len())
    }

    fn sync_file(&self, path: &Path) -> RkResult<()> {
        let file = OpenOptions::new().write(true).open(path)?;
        file.sync_data()?;
        Ok(())
    }

    fn truncate(&self, path: &Path, len: u64) -> RkResult<()> {
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(len)?;
        file.sync_data()?;
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> RkResult<()> {
        std::fs::rename(from, to)?;
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> RkResult<()> {
        if path.exists() {
            std::fs::remove_file(path)?;
        }
        Ok(())
    }

    fn exists(&self, path: &Path) -> bool {
        path.exists()
    }
}

/// Fault-injecting wrapper over `PosixIo` for deterministic crash, ENOSPC & bad-disk testing.
#[derive(Debug, Default)]
pub struct FaultInjectingIo {
    inner: PosixIo,
    fail_writes: AtomicBool,
    fail_sync: AtomicBool,
    /// When > 0, simulates a torn write by writing only this many bytes before returning EIO.
    torn_write_bytes: AtomicUsize,
    /// When > 0, simulates physical disk full (`ENOSPC` / `ErrorKind::StorageFull`) once exceeded.
    disk_quota_bytes: AtomicU64,
    bytes_written: AtomicU64,
}

impl FaultInjectingIo {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_fail_writes(&self, fail: bool) {
        self.fail_writes.store(fail, Ordering::SeqCst);
    }

    pub fn set_fail_sync(&self, fail: bool) {
        self.fail_sync.store(fail, Ordering::SeqCst);
    }

    pub fn set_torn_write_bytes(&self, bytes: usize) {
        self.torn_write_bytes.store(bytes, Ordering::SeqCst);
    }

    /// Sets a byte write quota (0 = unlimited). Writes exceeding it fail with `ErrorKind::StorageFull`.
    pub fn set_disk_quota_bytes(&self, quota: u64) {
        self.disk_quota_bytes.store(quota, Ordering::SeqCst);
    }

    pub fn reset_bytes_written(&self) {
        self.bytes_written.store(0, Ordering::SeqCst);
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written.load(Ordering::SeqCst)
    }

    fn check_quota(&self, incoming: u64) -> RkResult<()> {
        let quota = self.disk_quota_bytes.load(Ordering::SeqCst);
        if quota > 0 {
            let cur = self.bytes_written.load(Ordering::SeqCst);
            if cur.saturating_add(incoming) > quota {
                return Err(RkError::Io(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    format!("ENOSPC: simulated disk full (used={cur}, incoming={incoming}, quota={quota})"),
                )));
            }
        }
        Ok(())
    }
}

impl StorageIo for FaultInjectingIo {
    fn create_dir_all(&self, path: &Path) -> RkResult<()> {
        self.inner.create_dir_all(path)
    }

    fn append_vectored(&self, path: &Path, chunks: &[&[u8]]) -> RkResult<u64> {
        let torn = self.torn_write_bytes.swap(0, Ordering::SeqCst);
        if torn > 0 {
            let mut combined = Vec::new();
            for c in chunks {
                combined.extend_from_slice(c);
            }
            let partial = &combined[..torn.min(combined.len())];
            let _ = self.inner.append_vectored(path, &[partial]);
            return Err(RkError::Io(std::io::Error::other("injected torn write")));
        }
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(RkError::Io(std::io::Error::other("injected write EIO")));
        }
        let incoming: u64 = chunks.iter().map(|c| c.len() as u64).sum();
        self.check_quota(incoming)?;
        let pos = self.inner.append_vectored(path, chunks)?;
        self.bytes_written.fetch_add(incoming, Ordering::SeqCst);
        Ok(pos)
    }

    fn write_all_overwrite(&self, path: &Path, data: &[u8]) -> RkResult<()> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(RkError::Io(std::io::Error::other("injected write EIO")));
        }
        self.check_quota(data.len() as u64)?;
        self.inner.write_all_overwrite(path, data)?;
        self.bytes_written
            .fetch_add(data.len() as u64, Ordering::SeqCst);
        Ok(())
    }

    fn read_at(&self, path: &Path, offset: u64, len: usize) -> RkResult<Vec<u8>> {
        self.inner.read_at(path, offset, len)
    }

    fn read_all(&self, path: &Path) -> RkResult<Vec<u8>> {
        self.inner.read_all(path)
    }

    fn file_len(&self, path: &Path) -> RkResult<u64> {
        self.inner.file_len(path)
    }

    fn sync_file(&self, path: &Path) -> RkResult<()> {
        if self.fail_sync.load(Ordering::SeqCst) {
            return Err(RkError::Io(std::io::Error::other("injected fsync EIO")));
        }
        self.inner.sync_file(path)
    }

    fn truncate(&self, path: &Path, len: u64) -> RkResult<()> {
        self.inner.truncate(path, len)
    }

    fn rename(&self, from: &Path, to: &Path) -> RkResult<()> {
        self.inner.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> RkResult<()> {
        self.inner.remove_file(path)
    }

    fn exists(&self, path: &Path) -> bool {
        self.inner.exists(path)
    }
}
