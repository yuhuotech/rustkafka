use std::path::Path;

/// Detected host/container hardware profile used for zero-config auto-tuning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HardwareProfile {
    pub cpu_cores: usize,
    pub available_memory_bytes: u64,
    pub os: &'static str,
    pub supports_sendfile: bool,
    pub supports_io_uring: bool,
}

impl HardwareProfile {
    pub fn detect() -> Self {
        let host_cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let cpu_cores = parse_cgroup_cpu_max(Path::new("/sys/fs/cgroup/cpu.max"))
            .map(|cg| host_cores.min(cg).max(1))
            .unwrap_or(host_cores);
        let available_memory_bytes = detect_memory_bytes();
        let os = std::env::consts::OS;
        let supports_sendfile = cfg!(target_os = "linux");
        let supports_io_uring = cfg!(target_os = "linux");
        Self {
            cpu_cores,
            available_memory_bytes,
            os,
            supports_sendfile,
            supports_io_uring,
        }
    }

    /// Computes recommended global request/cache memory budget (25% of available RAM, bounded 64MB..16GB).
    pub fn recommended_memory_budget_bytes(&self) -> usize {
        let quarter = self.available_memory_bytes / 4;
        let clamped = quarter.clamp(64 * 1024 * 1024, 16 * 1024 * 1024 * 1024);
        clamped as usize
    }

    /// Computes recommended global hot-tail cache budget (bounded 32MB..256MB;
    /// larger multi-GB working sets rely on the OS page cache without double-buffering).
    pub fn recommended_hot_tail_cache_bytes(&self) -> usize {
        let pct = (self.available_memory_bytes * 5) / 100;
        let clamped = pct.clamp(32 * 1024 * 1024, 256 * 1024 * 1024);
        clamped as usize
    }

    pub fn recommended_io_threads(&self) -> usize {
        (self.cpu_cores / 2).clamp(2, 16)
    }
}

fn detect_memory_bytes() -> u64 {
    // 1. Container cgroup v2 limit
    if let Some(limit) = parse_cgroup_memory_limit(Path::new("/sys/fs/cgroup/memory.max")) {
        return limit;
    }
    // 2. Container cgroup v1 limit
    if let Some(limit) = parse_cgroup_memory_limit(Path::new(
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    )) {
        return limit;
    }
    // 3. Linux /proc/meminfo
    if let Ok(content) = std::fs::read_to_string("/proc/meminfo")
        && let Some(bytes) = parse_proc_meminfo(&content)
    {
        return bytes;
    }
    // 4. Safe portable default (4 GiB) when sysctl/proc is unavailable
    4 * 1024 * 1024 * 1024
}

pub(crate) fn parse_cgroup_cpu_max(path: &Path) -> Option<usize> {
    let text = std::fs::read_to_string(path).ok()?;
    let mut parts = text.split_whitespace();
    let quota_str = parts.next()?;
    let period_str = parts.next()?;
    if quota_str == "max" {
        return None;
    }
    let quota: u64 = quota_str.parse().ok()?;
    let period: u64 = period_str.parse().ok()?;
    if quota == 0 || period == 0 {
        return None;
    }
    Some(quota.div_ceil(period).max(1) as usize)
}

pub(crate) fn parse_cgroup_memory_limit(path: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(path).ok()?;
    let trimmed = text.trim();
    if trimmed == "max" {
        return None;
    }
    let val: u64 = trimmed.parse().ok()?;
    // Ignore sentinel "unlimited" values (>= 1 PiB on cgroup v1) while still supporting
    // large multi-TiB production servers (1 TiB..1024 TiB).
    if val == 0 || val >= (1_u64 << 50) {
        return None;
    }
    Some(val)
}

pub(crate) fn parse_proc_meminfo(content: &str) -> Option<u64> {
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb * 1024);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hardware_profile_detects_sensible_defaults() {
        let profile = HardwareProfile::detect();
        assert!(profile.cpu_cores >= 1);
        assert!(profile.available_memory_bytes >= 64 * 1024 * 1024);
        assert!(profile.recommended_memory_budget_bytes() >= 64 * 1024 * 1024);
        assert!(profile.recommended_hot_tail_cache_bytes() >= 32 * 1024 * 1024);
        assert!(profile.recommended_io_threads() >= 2);
    }

    #[test]
    fn parses_meminfo_and_cgroup_limits() {
        let sample = "MemTotal:       16384000 kB\nMemFree:         4000000 kB\n";
        assert_eq!(parse_proc_meminfo(sample), Some(16_384_000 * 1024));
        assert_eq!(parse_proc_meminfo("NothingHere: 1\n"), None);

        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("memory.max");
        std::fs::write(&p, "max\n").unwrap();
        assert_eq!(parse_cgroup_memory_limit(&p), None);

        std::fs::write(&p, "2147483648\n").unwrap();
        assert_eq!(parse_cgroup_memory_limit(&p), Some(2 * 1024 * 1024 * 1024));

        std::fs::write(&p, "9223372036854771712\n").unwrap();
        assert_eq!(parse_cgroup_memory_limit(&p), None);

        // 2 TiB real memory limit must be accepted (below 1 PiB sentinel)
        let two_tib = 2_u64 * (1_u64 << 40);
        std::fs::write(&p, format!("{two_tib}\n")).unwrap();
        assert_eq!(parse_cgroup_memory_limit(&p), Some(two_tib));

        // cgroup v2 cpu.max parsing
        let cpu_p = dir.path().join("cpu.max");
        std::fs::write(&cpu_p, "max 100000\n").unwrap();
        assert_eq!(parse_cgroup_cpu_max(&cpu_p), None);
        std::fs::write(&cpu_p, "250000 100000\n").unwrap();
        assert_eq!(parse_cgroup_cpu_max(&cpu_p), Some(3));
    }
}
