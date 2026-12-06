//! Pre-flight host and configuration diagnostics (`rustkafka doctor`).

use std::net::SocketAddr;
use std::path::Path;

use serde::Serialize;

use super::schema::{AuthMode, Config, RunMode};
use crate::hardware::HardwareProfile;

/// Outcome severity of an individual [`DoctorCheck`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum CheckStatus {
    Ok,
    Warn,
    Fail,
}

/// Structured result produced by [`Config::doctor_checks`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DoctorCheck {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
    pub recommendation: Option<String>,
}

impl Config {
    /// Runs built-in environment & configuration pre-flight diagnostics (`rustkafka doctor`).
    pub fn doctor_checks(&self) -> Vec<DoctorCheck> {
        let hw = HardwareProfile::detect();
        let mut checks = Vec::new();

        match self.validate_with_hardware(&hw) {
            Ok(()) => checks.push(DoctorCheck {
                name: "config.validation".into(),
                status: CheckStatus::Ok,
                detail: format!(
                    "mode={:?}, node_id={}, listen={}",
                    self.mode, self.node_id, self.listen_addr
                ),
                recommendation: None,
            }),
            Err(e) => checks.push(DoctorCheck {
                name: "config.validation".into(),
                status: CheckStatus::Fail,
                detail: e.to_string(),
                recommendation: Some("Fix invalid fields in rustkafka.toml or CLI flags".into()),
            }),
        }

        checks.push(DoctorCheck {
            name: "hardware.cpu_and_memory".into(),
            status: CheckStatus::Ok,
            detail: format!(
                "os={}, cores={}, ram={}MB, auto_budget={}MB, io_threads={}",
                hw.os,
                hw.cpu_cores,
                hw.available_memory_bytes / (1024 * 1024),
                hw.recommended_memory_budget_bytes() / (1024 * 1024),
                hw.recommended_io_threads()
            ),
            recommendation: None,
        });

        if self.mode == RunMode::Cluster && self.advertise_host == "127.0.0.1" {
            checks.push(DoctorCheck {
                name: "network.advertise_host".into(),
                status: CheckStatus::Warn,
                detail: "Cluster mode is advertising 127.0.0.1".into(),
                recommendation: Some(
                    "Set --advertise or advertise_host to a routable LAN/VPC IP for multi-host clusters".into(),
                ),
            });
        } else {
            checks.push(DoctorCheck {
                name: "network.advertise_host".into(),
                status: CheckStatus::Ok,
                detail: format!("advertise_host={}", self.advertise_host),
                recommendation: None,
            });
        }

        if self.security.auth == AuthMode::Plain && !self.security.tls {
            checks.push(DoctorCheck {
                name: "security.transport".into(),
                status: CheckStatus::Warn,
                detail: "SASL/PLAIN enabled without TLS".into(),
                recommendation: Some(
                    "Enable security.tls=true to protect credentials in transit".into(),
                ),
            });
        } else {
            checks.push(DoctorCheck {
                name: "security.transport".into(),
                status: CheckStatus::Ok,
                detail: format!(
                    "tls={}, auth={:?}, acl={}",
                    self.security.tls, self.security.auth, self.security.acl_enabled
                ),
                recommendation: None,
            });
        }

        if let Ok(addr) = self.http_addr.parse::<SocketAddr>()
            && !addr.ip().is_loopback()
            && self.security.admin_http_token.is_none()
            && self.security.auth == AuthMode::None
        {
            checks.push(DoctorCheck {
                name: "security.admin_http".into(),
                status: CheckStatus::Warn,
                detail: format!(
                    "http_addr={} is non-loopback without admin_http_token",
                    self.http_addr
                ),
                recommendation: Some(
                    "Bind http_addr to 127.0.0.1:18080 or configure security.admin_http_token"
                        .into(),
                ),
            });
        }

        let io_status = if hw.supports_sendfile {
            "Linux zero-copy sendfile enabled"
        } else {
            "Portable POSIX I/O backend active (Linux enables sendfile/io_uring)"
        };
        checks.push(DoctorCheck {
            name: "storage.io_backend".into(),
            status: CheckStatus::Ok,
            detail: format!(
                "configured={:?}, runtime={io_status}",
                self.advanced.io_backend
            ),
            recommendation: None,
        });

        // Check TLS/Kerberos file readability when configured
        for (label, opt_path) in [
            ("security.cert_path", self.security.cert_path.as_deref()),
            ("security.key_path", self.security.key_path.as_deref()),
            (
                "security.ca_cert_path",
                self.security.ca_cert_path.as_deref(),
            ),
            (
                "security.kerberos_keytab_path",
                self.security.kerberos_keytab_path.as_deref(),
            ),
        ] {
            if let Some(p) = opt_path {
                if std::fs::metadata(p).is_ok() {
                    checks.push(DoctorCheck {
                        name: label.into(),
                        status: CheckStatus::Ok,
                        detail: format!("readable: {}", p.display()),
                        recommendation: None,
                    });
                } else {
                    checks.push(DoctorCheck {
                        name: label.into(),
                        status: CheckStatus::Fail,
                        detail: format!("configured file not found or unreadable: {}", p.display()),
                        recommendation: Some("Verify path and file permissions".into()),
                    });
                }
            }
        }

        // Check data_dirs parent/directory writability in non-ephemeral modes
        if self.mode != RunMode::Ephemeral {
            let mut unwritable = Vec::new();
            for dir in &self.data_dirs {
                let probe_dir = if dir.exists() {
                    dir.as_path()
                } else {
                    dir.parent()
                        .filter(|p| !p.as_os_str().is_empty())
                        .unwrap_or_else(|| Path::new("."))
                };
                let ok = std::fs::metadata(probe_dir)
                    .map(|m| m.is_dir() && !m.permissions().readonly())
                    .unwrap_or(false);
                if !ok {
                    unwritable.push(dir.display().to_string());
                }
            }
            if unwritable.is_empty() {
                checks.push(DoctorCheck {
                    name: "storage.data_dirs".into(),
                    status: CheckStatus::Ok,
                    detail: format!("{} data dir(s) writable", self.data_dirs.len()),
                    recommendation: None,
                });
            } else {
                checks.push(DoctorCheck {
                    name: "storage.data_dirs".into(),
                    status: CheckStatus::Fail,
                    detail: format!("unwritable data_dir(s): {}", unwritable.join(", ")),
                    recommendation: Some(
                        "Ensure directories exist and are writable by the broker user".into(),
                    ),
                });
            }
        }

        // Check OS open file descriptor soft limit on Linux via /proc/self/limits
        if let Ok(limits) = std::fs::read_to_string("/proc/self/limits") {
            for line in limits.lines() {
                if let Some(rest) = line.strip_prefix("Max open files") {
                    if let Some(soft_str) = rest.split_whitespace().next()
                        && let Ok(soft) = soft_str.parse::<u64>()
                    {
                        let (status, rec) = if soft < 1024 {
                            (
                                CheckStatus::Fail,
                                Some(
                                    "Raise open FD limit (ulimit -n 65536 / LimitNOFILE=65536)"
                                        .into(),
                                ),
                            )
                        } else if soft < 8192 {
                            (
                                CheckStatus::Warn,
                                Some(
                                    "Recommended open FD limit is >= 65536 for production brokers"
                                        .into(),
                                ),
                            )
                        } else {
                            (CheckStatus::Ok, None)
                        };
                        checks.push(DoctorCheck {
                            name: "os.open_files_limit".into(),
                            status,
                            detail: format!("soft RLIMIT_NOFILE={soft}"),
                            recommendation: rec,
                        });
                    }
                    break;
                }
            }
        }

        checks
    }
}
