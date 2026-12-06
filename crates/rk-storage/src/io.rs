use std::fs::{File, OpenOptions};
use std::io::{IoSlice, Write};
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use rk_common::{RkError, RkResult};

#[cfg(unix)]
use std::os::unix::fs::FileExt;

#[cfg(target_os = "macos")]
const MAX_CACHED_FDS: usize = 64;
#[cfg(not(target_os = "macos"))]
const MAX_CACHED_FDS: usize = 512;
const MAX_POOLED_READ_BUFS: usize = 32;
const MAX_POOLED_BUF_CAP: usize = 4 * 1024 * 1024;

/// Recycled page-faulted read buffer returned to the pool automatically when the last
/// zero-copy `Bytes` slice drops after `writev(2)` completes — eliminates Linux `mmap`/`munmap`
/// page-fault storms and `memset(0)` zero-fills in 100% safe Rust (`#![forbid(unsafe_code)]`).
struct PooledBuf {
    buf: Vec<u8>,
    len: usize,
    pool: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl AsRef<[u8]> for PooledBuf {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.buf);
        if v.capacity() >= 64 * 1024 && v.capacity() <= MAX_POOLED_BUF_CAP {
            let mut pool = self.pool.lock();
            if pool.len() < MAX_POOLED_READ_BUFS {
                pool.push(v);
            }
        }
    }
}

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
    fn read_at_bytes(&self, path: &Path, offset: u64, len: usize) -> RkResult<Bytes> {
        Ok(Bytes::from(self.read_at(path, offset, len)?))
    }
    fn read_all(&self, path: &Path) -> RkResult<Vec<u8>>;
    fn file_len(&self, path: &Path) -> RkResult<u64>;
    fn sync_file(&self, path: &Path) -> RkResult<()>;
    fn sync_dir(&self, path: &Path) -> RkResult<()> {
        let _ = path;
        Ok(())
    }
    fn write_atomic_durable(&self, path: &Path, data: &[u8]) -> RkResult<()> {
        static NEXT_TMP_SEQ: AtomicU64 = AtomicU64::new(0);
        let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let mut tmp_name = path
            .file_name()
            .map(|n| n.to_os_string())
            .unwrap_or_default();
        tmp_name.push(format!(".tmp.{}.{seq}", std::process::id()));
        let tmp = path.with_file_name(tmp_name);
        if let Err(err) = self.write_all_overwrite(&tmp, data) {
            let _ = self.remove_file(&tmp);
            return Err(err);
        }
        if let Err(err) = self.rename(&tmp, path) {
            let _ = self.remove_file(&tmp);
            return Err(err);
        }
        if let Some(parent) = path.parent() {
            self.sync_dir(parent)?;
        }
        Ok(())
    }
    fn truncate(&self, path: &Path, len: u64) -> RkResult<()>;
    fn rename(&self, from: &Path, to: &Path) -> RkResult<()>;
    fn remove_file(&self, path: &Path) -> RkResult<()>;
    fn exists(&self, path: &Path) -> bool;
    /// Releases any cached write handle for `path` (e.g., when a log segment is sealed).
    fn close_writer(&self, path: &Path) {
        let _ = path;
    }
    /// Releases all cached reader/writer handles under `dir` (e.g., before deleting a partition directory).
    fn close_dir(&self, dir: &Path) {
        let _ = dir;
    }
    /// Reports resident buffer-pool memory held by this I/O backend for broker memory metrics.
    fn pooled_memory_bytes(&self) -> usize {
        0
    }
}

#[derive(Debug)]
struct CachedWriter {
    file: Arc<File>,
    len: u64,
}

#[cfg(unix)]
type CachedReader = Arc<File>;

#[cfg(not(unix))]
type CachedReader = Arc<Mutex<File>>;

/// High-performance POSIX file I/O backend with bounded open-FD caching:
/// - Appends reuse cached append-mode FDs + `write_vectored` (eliminates open/fstat/close per batch).
/// - Reads on Unix reuse cached FDs + lock-free `FileExt::read_at` (`pread(2)`) for concurrent consumers.
#[derive(Debug, Default)]
pub struct PosixIo {
    writers: DashMap<PathBuf, Arc<Mutex<CachedWriter>>>,
    readers: DashMap<PathBuf, CachedReader>,
    read_pool: Arc<Mutex<Vec<Vec<u8>>>>,
    /// Monotonic generation bumped on every `invalidate`/`clear_fd_caches` so concurrent
    /// `File::open` calls cannot re-insert an unlinked pre-compaction inode into the cache.
    invalidation_gen: AtomicU64,
    /// Monotonic touch sequence used for approximate LRU eviction of open FDs.
    touch_seq: AtomicU64,
    writer_lru: DashMap<PathBuf, u64>,
    reader_lru: DashMap<PathBuf, u64>,
}

impl PosixIo {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cached_writer_count(&self) -> usize {
        self.writers.len()
    }

    pub fn cached_reader_count(&self) -> usize {
        self.readers.len()
    }

    fn take_read_buf(&self, min_len: usize) -> Vec<u8> {
        let mut buf = self.read_pool.lock().pop().unwrap_or_default();
        if buf.len() < min_len {
            buf.resize(min_len, 0);
        }
        buf
    }

    fn invalidate(&self, path: &Path) {
        self.invalidation_gen.fetch_add(1, Ordering::AcqRel);
        self.writers.remove(path);
        self.readers.remove(path);
        self.writer_lru.remove(path);
        self.reader_lru.remove(path);
    }

    fn clear_fd_caches(&self) {
        self.invalidation_gen.fetch_add(1, Ordering::AcqRel);
        self.writers.clear();
        self.readers.clear();
        self.writer_lru.clear();
        self.reader_lru.clear();
    }

    fn evict_oldest(
        cache_keys: Vec<(PathBuf, u64)>,
        count: usize,
        remove_fn: impl Fn(&PathBuf),
    ) {
        let mut sorted = cache_keys;
        sorted.sort_unstable_by_key(|(_, seq)| *seq);
        for (k, _) in sorted.into_iter().take(count) {
            remove_fn(&k);
        }
    }

    fn get_or_open_writer(&self, path: &Path) -> RkResult<Arc<Mutex<CachedWriter>>> {
        if let Some(w) = self.writers.get(path) {
            let seq = self.touch_seq.fetch_add(1, Ordering::Relaxed);
            self.writer_lru.insert(path.to_path_buf(), seq);
            return Ok(Arc::clone(w.value()));
        }
        if self.writers.len() >= MAX_CACHED_FDS {
            let keys: Vec<(PathBuf, u64)> = self
                .writers
                .iter()
                .map(|e| {
                    let s = self.writer_lru.get(e.key()).map(|v| *v.value()).unwrap_or(0);
                    (e.key().clone(), s)
                })
                .collect();
            Self::evict_oldest(keys, MAX_CACHED_FDS / 2, |k| {
                self.writers.remove(k);
                self.writer_lru.remove(k);
            });
        }
        let gen_before = self.invalidation_gen.load(Ordering::Acquire);
        let file = match OpenOptions::new().create(true).append(true).open(path) {
            Ok(f) => f,
            Err(err) if matches!(err.raw_os_error(), Some(23 | 24)) => {
                self.clear_fd_caches();
                OpenOptions::new().create(true).append(true).open(path)?
            }
            Err(err) => return Err(err.into()),
        };
        let len = file.metadata()?.len();
        let entry = Arc::new(Mutex::new(CachedWriter {
            file: Arc::new(file),
            len,
        }));
        if self.invalidation_gen.load(Ordering::Acquire) != gen_before {
            // A concurrent rename/truncate/remove invalidated caches while opening; return
            // the freshly opened handle without caching a potentially stale inode.
            return Ok(entry);
        }
        let seq = self.touch_seq.fetch_add(1, Ordering::Relaxed);
        self.writer_lru.insert(path.to_path_buf(), seq);
        let arc = self
            .writers
            .entry(path.to_path_buf())
            .or_insert_with(|| Arc::clone(&entry));
        Ok(Arc::clone(arc.value()))
    }

    fn get_or_open_reader(&self, path: &Path) -> RkResult<CachedReader> {
        if let Some(r) = self.readers.get(path) {
            let seq = self.touch_seq.fetch_add(1, Ordering::Relaxed);
            self.reader_lru.insert(path.to_path_buf(), seq);
            return Ok(Arc::clone(r.value()));
        }
        if self.readers.len() >= MAX_CACHED_FDS {
            let keys: Vec<(PathBuf, u64)> = self
                .readers
                .iter()
                .map(|e| {
                    let s = self.reader_lru.get(e.key()).map(|v| *v.value()).unwrap_or(0);
                    (e.key().clone(), s)
                })
                .collect();
            Self::evict_oldest(keys, MAX_CACHED_FDS / 2, |k| {
                self.readers.remove(k);
                self.reader_lru.remove(k);
            });
        }
        let gen_before = self.invalidation_gen.load(Ordering::Acquire);
        let file = match File::open(path) {
            Ok(f) => f,
            Err(err) if matches!(err.raw_os_error(), Some(23 | 24)) => {
                self.clear_fd_caches();
                File::open(path)?
            }
            Err(err) => return Err(err.into()),
        };
        #[cfg(unix)]
        let entry = Arc::new(file);
        #[cfg(not(unix))]
        let entry = Arc::new(Mutex::new(file));
        if self.invalidation_gen.load(Ordering::Acquire) != gen_before {
            return Ok(entry);
        }
        let seq = self.touch_seq.fetch_add(1, Ordering::Relaxed);
        self.reader_lru.insert(path.to_path_buf(), seq);
        let arc = self
            .readers
            .entry(path.to_path_buf())
            .or_insert_with(|| Arc::clone(&entry));
        Ok(Arc::clone(arc.value()))
    }
}

fn write_all_slices(mut file: &File, chunks: &[&[u8]]) -> std::io::Result<usize> {
    if chunks.is_empty() {
        return Ok(0);
    }
    if chunks.len() == 1 {
        file.write_all(chunks[0])?;
        return Ok(chunks[0].len());
    }
    let total: usize = chunks.iter().map(|c| c.len()).sum();
    if chunks.len() <= 16 {
        let mut io_slices = [IoSlice::new(&[]); 16];
        for (i, c) in chunks.iter().enumerate() {
            io_slices[i] = IoSlice::new(c);
        }
        let mut slice_idx = 0usize;
        let mut inner_off = 0usize;
        while slice_idx < chunks.len() {
            let written = if inner_off == 0 {
                file.write_vectored(&io_slices[slice_idx..chunks.len()])?
            } else {
                file.write(&chunks[slice_idx][inner_off..])?
            };
            if written == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "write_vectored returned 0 bytes",
                ));
            }
            let mut rem = written;
            while rem > 0 && slice_idx < chunks.len() {
                let avail = chunks[slice_idx].len() - inner_off;
                if rem >= avail {
                    rem -= avail;
                    slice_idx += 1;
                    inner_off = 0;
                } else {
                    inner_off += rem;
                    rem = 0;
                }
            }
        }
    } else {
        for c in chunks {
            file.write_all(c)?;
        }
    }
    Ok(total)
}

impl StorageIo for PosixIo {
    fn create_dir_all(&self, path: &Path) -> RkResult<()> {
        std::fs::create_dir_all(path)?;
        Ok(())
    }

    fn append_vectored(&self, path: &Path, chunks: &[&[u8]]) -> RkResult<u64> {
        let writer = self.get_or_open_writer(path)?;
        let mut w = writer.lock();
        let start_pos = w.len;
        if chunks.is_empty() {
            return Ok(start_pos);
        }
        match write_all_slices(&w.file, chunks) {
            Ok(written) => {
                w.len += written as u64;
                Ok(start_pos)
            }
            Err(e) => {
                drop(w);
                self.invalidate(path);
                Err(RkError::Io(e))
            }
        }
    }

    fn write_all_overwrite(&self, path: &Path, data: &[u8]) -> RkResult<()> {
        self.invalidate(path);
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        file.write_all(data)?;
        file.sync_all()?;
        Ok(())
    }

    fn read_at(&self, path: &Path, offset: u64, len: usize) -> RkResult<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let reader = self.get_or_open_reader(path)?;
        #[cfg(unix)]
        {
            let mut buf = vec![0u8; len];
            let mut filled = 0usize;
            while filled < len {
                let n = reader.read_at(&mut buf[filled..], offset + filled as u64)?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            buf.truncate(filled);
            Ok(buf)
        }
        #[cfg(not(unix))]
        {
            let mut file = reader.lock();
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
    }

    fn read_at_bytes(&self, path: &Path, offset: u64, len: usize) -> RkResult<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let reader = self.get_or_open_reader(path)?;
        let mut buf = self.take_read_buf(len);
        #[cfg(unix)]
        let filled = {
            let mut filled = 0usize;
            while filled < len {
                let n = reader.read_at(&mut buf[filled..len], offset + filled as u64)?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            filled
        };
        #[cfg(not(unix))]
        let filled = {
            let mut file = reader.lock();
            let file_len = file.metadata()?.len();
            if offset >= file_len {
                0
            } else {
                let readable = ((file_len - offset) as usize).min(len);
                file.seek(SeekFrom::Start(offset))?;
                file.read_exact(&mut buf[..readable])?;
                readable
            }
        };
        Ok(Bytes::from_owner(PooledBuf {
            buf,
            len: filled,
            pool: Arc::clone(&self.read_pool),
        }))
    }

    fn read_all(&self, path: &Path) -> RkResult<Vec<u8>> {
        Ok(std::fs::read(path)?)
    }

    fn file_len(&self, path: &Path) -> RkResult<u64> {
        if let Some(w) = self.writers.get(path) {
            return Ok(w.value().lock().len);
        }
        Ok(std::fs::metadata(path)?.len())
    }

    fn sync_file(&self, path: &Path) -> RkResult<()> {
        // Clone the Arc<File> and drop both the DashMap ref and writer mutex before
        // invoking fdatasync(2), so concurrent appends are never stalled by disk flush latency.
        let cached = self
            .writers
            .get(path)
            .map(|w| Arc::clone(&w.value().lock().file));
        if let Some(file) = cached {
            file.sync_data()?;
            return Ok(());
        }
        let file = OpenOptions::new().write(true).open(path)?;
        file.sync_data()?;
        Ok(())
    }

    fn sync_dir(&self, path: &Path) -> RkResult<()> {
        #[cfg(unix)]
        {
            let dir = File::open(path)?;
            dir.sync_all()?;
        }
        #[cfg(not(unix))]
        {
            let _ = path;
        }
        Ok(())
    }

    fn truncate(&self, path: &Path, len: u64) -> RkResult<()> {
        self.invalidate(path);
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(len)?;
        file.sync_data()?;
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> RkResult<()> {
        self.invalidate(from);
        self.invalidate(to);
        std::fs::rename(from, to)?;
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> RkResult<()> {
        self.invalidate(path);
        if path.exists() {
            std::fs::remove_file(path)?;
        }
        Ok(())
    }

    fn exists(&self, path: &Path) -> bool {
        path.exists()
    }

    fn close_writer(&self, path: &Path) {
        self.writers.remove(path);
    }

    fn close_dir(&self, dir: &Path) {
        self.writers.retain(|k, _| !k.starts_with(dir));
        self.readers.retain(|k, _| !k.starts_with(dir));
    }

    fn pooled_memory_bytes(&self) -> usize {
        self.read_pool
            .lock()
            .iter()
            .map(Vec::capacity)
            .sum()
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

    fn read_at_bytes(&self, path: &Path, offset: u64, len: usize) -> RkResult<Bytes> {
        self.inner.read_at_bytes(path, offset, len)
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

    fn sync_dir(&self, path: &Path) -> RkResult<()> {
        if self.fail_sync.load(Ordering::SeqCst) {
            return Err(RkError::Io(std::io::Error::other("injected dir fsync EIO")));
        }
        self.inner.sync_dir(path)
    }

    fn truncate(&self, path: &Path, len: u64) -> RkResult<()> {
        self.inner.truncate(path, len)
    }

    fn rename(&self, from: &Path, to: &Path) -> RkResult<()> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(RkError::Io(std::io::Error::other("injected write EIO")));
        }
        self.inner.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> RkResult<()> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(RkError::Io(std::io::Error::other("injected write EIO")));
        }
        self.inner.remove_file(path)
    }

    fn exists(&self, path: &Path) -> bool {
        self.inner.exists(path)
    }

    fn close_writer(&self, path: &Path) {
        self.inner.close_writer(path);
    }

    fn close_dir(&self, dir: &Path) {
        self.inner.close_dir(dir);
    }

    fn pooled_memory_bytes(&self) -> usize {
        self.inner.pooled_memory_bytes()
    }
}
