//! Pure configuration validation routines.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use rk_common::{RkError, RkResult};

use super::schema::{AuthMode, Config, TieredBackendKind};
use crate::hardware::HardwareProfile;
use crate::units::parse_byte_size;

impl Config {
    /// Validates all configuration fields, ports, security constraints, and unit strings.
    pub fn validate(&self) -> RkResult<()> {
        if self.node_id < 0 {
            return Err(RkError::Config("node_id must be >= 0".into()));
        }
        let listen_sa: SocketAddr = self.listen_addr.parse().map_err(|e| {
            RkError::Config(format!("invalid listen_addr '{}': {e}", self.listen_addr))
        })?;
        let cluster_sa: SocketAddr = self.cluster_addr.parse().map_err(|e| {
            RkError::Config(format!("invalid cluster_addr '{}': {e}", self.cluster_addr))
        })?;
        let http_sa: SocketAddr = self
            .http_addr
            .parse()
            .map_err(|e| RkError::Config(format!("invalid http_addr '{}': {e}", self.http_addr)))?;

        let addrs_conflict = |a: SocketAddr, b: SocketAddr| {
            a.port() != 0
                && a.port() == b.port()
                && (a.ip() == b.ip() || a.ip().is_unspecified() || b.ip().is_unspecified())
        };
        if addrs_conflict(listen_sa, cluster_sa)
            || addrs_conflict(listen_sa, http_sa)
            || addrs_conflict(cluster_sa, http_sa)
        {
            return Err(RkError::Config(
                "listen_addr, cluster_addr, and http_addr must not use conflicting non-zero ports"
                    .into(),
            ));
        }

        if self.advertise_host.trim().is_empty()
            || self.advertise_host == "0.0.0.0"
            || self.advertise_host == "::"
        {
            return Err(RkError::Config(
                "advertise_host cannot be empty, '0.0.0.0', or '::'; set a routable IP or hostname"
                    .into(),
            ));
        }
        if self.data_dirs.is_empty() {
            return Err(RkError::Config(
                "data_dirs must contain at least one directory".into(),
            ));
        }
        let mut unique_dirs = BTreeSet::new();
        for dir in &self.data_dirs {
            if dir.as_os_str().is_empty() {
                return Err(RkError::Config("data_dirs contains an empty path".into()));
            }
            if !unique_dirs.insert(dir) {
                return Err(RkError::Config(format!(
                    "data_dirs contains duplicate path '{}'",
                    dir.display()
                )));
            }
        }
        if self.defaults.num_partitions <= 0 {
            return Err(RkError::Config(
                "defaults.num_partitions must be > 0".into(),
            ));
        }
        if self.defaults.replication_factor <= 0 {
            return Err(RkError::Config(
                "defaults.replication_factor must be > 0".into(),
            ));
        }
        if self.defaults.min_insync_replicas <= 0
            || self.defaults.min_insync_replicas > self.defaults.replication_factor
        {
            return Err(RkError::Config(
                "defaults.min_insync_replicas must be between 1 and defaults.replication_factor"
                    .into(),
            ));
        }
        if (self.security.tls || self.security.cluster_tls)
            && (self.security.cert_path.is_none() || self.security.key_path.is_none())
        {
            return Err(RkError::Config(
                "security.tls=true or cluster_tls=true requires both cert_path and key_path".into(),
            ));
        }
        if self.security.require_client_cert && self.security.ca_cert_path.is_none() {
            return Err(RkError::Config(
                "security.require_client_cert=true requires ca_cert_path".into(),
            ));
        }
        for (field, val) in [
            (
                "security.admin_http_token",
                self.security.admin_http_token.as_deref(),
            ),
            (
                "security.cluster_auth_token",
                self.security.cluster_auth_token.as_deref(),
            ),
            (
                "security.oauth_shared_secret",
                self.security.oauth_shared_secret.as_deref(),
            ),
            (
                "security.inter_broker_password",
                self.security.inter_broker_password.as_deref(),
            ),
        ] {
            if let Some(s) = val
                && s.trim().is_empty()
            {
                return Err(RkError::Config(format!(
                    "{field} must not be empty or whitespace"
                )));
            }
        }
        if self.security.auth == AuthMode::Oauth
            && self.security.oauth_shared_secret.is_none()
            && self.security.oauth_jwks_endpoint_url.is_none()
        {
            return Err(RkError::Config(
                "security.auth=oauth requires oauth_shared_secret or oauth_jwks_endpoint_url"
                    .into(),
            ));
        }
        if self.security.oauth_jwks_refresh_secs == 0 {
            return Err(RkError::Config(
                "security.oauth_jwks_refresh_secs must be > 0".into(),
            ));
        }
        if self.security.auth == AuthMode::Gssapi && self.security.kerberos_keytab_path.is_none() {
            return Err(RkError::Config(
                "security.auth=gssapi requires security.kerberos_keytab_path".into(),
            ));
        }

        if self.advanced.flush_interval_ms == 0 {
            return Err(RkError::Config(
                "advanced.flush_interval_ms must be > 0".into(),
            ));
        }
        if self.advanced.max_connections == 0 {
            return Err(RkError::Config(
                "advanced.max_connections must be > 0".into(),
            ));
        }
        if self.advanced.max_open_fds == 0 {
            return Err(RkError::Config("advanced.max_open_fds must be > 0".into()));
        }
        if self.advanced.offsets_topic_partitions <= 0 {
            return Err(RkError::Config(
                "advanced.offsets_topic_partitions must be > 0".into(),
            ));
        }
        if self.advanced.transaction_topic_partitions <= 0 {
            return Err(RkError::Config(
                "advanced.transaction_topic_partitions must be > 0".into(),
            ));
        }
        if self.advanced.group_min_session_timeout_ms <= 0
            || self.advanced.group_min_session_timeout_ms
                > self.advanced.group_max_session_timeout_ms
        {
            return Err(RkError::Config(
                "advanced.group_min_session_timeout_ms must be > 0 and <= group_max_session_timeout_ms"
                    .into(),
            ));
        }
        if self.advanced.replica_lag_time_max_ms <= 0 {
            return Err(RkError::Config(
                "advanced.replica_lag_time_max_ms must be > 0".into(),
            ));
        }
        if self.tiered_storage.enabled {
            if self.tiered_storage.offload_interval_ms == 0 {
                return Err(RkError::Config(
                    "tiered_storage.offload_interval_ms must be > 0".into(),
                ));
            }
            if self.tiered_storage.backend == TieredBackendKind::S3 {
                if self
                    .tiered_storage
                    .s3_endpoint
                    .as_deref()
                    .is_none_or(|s| s.trim().is_empty())
                {
                    return Err(RkError::Config(
                        "tiered_storage.backend=s3 requires tiered_storage.s3_endpoint".into(),
                    ));
                }
                if self.tiered_storage.s3_bucket.trim().is_empty() {
                    return Err(RkError::Config(
                        "tiered_storage.backend=s3 requires non-empty tiered_storage.s3_bucket"
                            .into(),
                    ));
                }
            }
        }

        // Validate human-readable unit fields eagerly without unnecessary hardware probing
        let _ = self.retention_ms()?;
        let _ = self.retention_bytes()?;
        let _ = self.segment_size_bytes()?;
        let _ = self.max_message_bytes()?;
        let _ = self.socket_request_max_bytes()?;
        if let Some(s) = &self.advanced.memory_budget {
            let v = parse_byte_size(s)?;
            if v <= 0 {
                return Err(RkError::Config("memory_budget must be positive".into()));
            }
        }
        if let Some(s) = &self.advanced.hot_tail_cache {
            let v = parse_byte_size(s)?;
            if v < 0 {
                return Err(RkError::Config("hot_tail_cache cannot be negative".into()));
            }
        }

        Ok(())
    }

    /// Validates configuration and verifies effective memory budgets against a pre-detected
    /// [`HardwareProfile`] without probing host filesystems a second time.
    pub fn validate_with_hardware(&self, hw: &HardwareProfile) -> RkResult<()> {
        self.validate()?;
        let _ = self.effective_memory_budget_bytes(hw)?;
        let _ = self.effective_hot_tail_cache_bytes(hw)?;
        Ok(())
    }
}
