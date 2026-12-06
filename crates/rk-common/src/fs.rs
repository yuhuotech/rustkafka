//! Crash-safe atomic filesystem persistence utilities shared across RustKafka crates.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Generates a collision-free temporary file path next to `path` using the process ID
/// and a monotonically increasing sequence number.
pub fn unique_tmp_path(path: &Path) -> PathBuf {
    static NEXT_TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut tmp_name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    tmp_name.push(format!(".tmp.{}.{seq}", std::process::id()));
    path.with_file_name(tmp_name)
}

/// Flushes directory metadata for `path`'s parent directory to durable storage.
///
/// On platforms where opening a directory handle for `sync_all` is unsupported (e.g., Windows),
/// this is a no-op.
pub fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
            && let Ok(dir) = File::open(parent)
        {
            dir.sync_all()?;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Atomically writes `data` to `path` via a unique sibling temporary file, fsyncing both
/// the file data and the parent directory entry after rename.
pub fn write_atomic_durable(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let tmp = unique_tmp_path(path);
    let write_res = (|| -> std::io::Result<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    sync_parent_dir(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unique_tmp_path_is_sibling_and_distinct() {
        let target = Path::new("/tmp/state/offsets.json");
        let a = unique_tmp_path(target);
        let b = unique_tmp_path(target);
        assert_eq!(a.parent(), target.parent());
        assert_ne!(a, b);
        assert!(
            a.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("offsets.json.tmp.")
        );
    }

    #[test]
    fn write_atomic_durable_creates_overwrites_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("state.json");

        write_atomic_durable(&target, br#"{"v":1}"#).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), br#"{"v":1}"#);

        write_atomic_durable(&target, br#"{"v":2}"#).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), br#"{"v":2}"#);

        // No stray temporary files should remain
        let entries: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["state.json"]);

        // Writing into a non-existent directory fails cleanly
        let missing = dir.path().join("no-such-dir").join("file.dat");
        assert!(write_atomic_durable(&missing, b"x").is_err());
    }

    #[test]
    fn concurrent_write_atomic_durable_never_collides() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("concurrent.json");
        std::thread::scope(|s| {
            for i in 0..8 {
                let p = target.clone();
                s.spawn(move || {
                    for j in 0..16 {
                        let payload = format!(r#"{{"t":{i},"n":{j}}}"#);
                        write_atomic_durable(&p, payload.as_bytes()).unwrap();
                    }
                });
            }
        });
        let final_content = std::fs::read_to_string(&target).unwrap();
        assert!(final_content.starts_with(r#"{"t":"#) && final_content.ends_with('}'));
    }
}
