//! Configuration loading from TOML, environment overrides, and parsed unit accessors.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use rk_common::{RkError, RkResult};

use super::schema::{Config, FlushPolicy, RunMode};
use crate::hardware::HardwareProfile;
use crate::units::{parse_byte_size, parse_duration_ms};

impl Config {
    /// Parses a TOML configuration string, applies cluster-mode flush defaults when unset,
    /// and eagerly validates all fields.
    pub fn from_toml_str(content: &str) -> RkResult<Self> {
        let raw_val: toml::Value = toml::from_str(content)
            .map_err(|e| RkError::Config(format!("failed to parse TOML config: {e}")))?;
        let explicit_flush_policy = raw_val
            .get("advanced")
            .and_then(|t| t.get("flush_policy"))
            .is_some();
        let mut cfg: Config = raw_val
            .try_into()
            .map_err(|e| RkError::Config(format!("failed to deserialize TOML config: {e}")))?;
        if cfg.mode == RunMode::Cluster && !explicit_flush_policy {
            cfg.advanced.flush_policy = FlushPolicy::ReplicatedAsync;
        }
        cfg.validate()?;
        Ok(cfg)
    }

    /// Reads and validates a TOML configuration file from disk.
    pub fn from_file(path: &Path) -> RkResult<Self> {
        let content = std::fs::read_to_string(path).map_err(|e| {
            RkError::Config(format!(
                "failed to read config file {}: {e}",
                path.display()
            ))
        })?;
        Self::from_toml_str(&content)
    }

    /// Applies `RUSTKAFKA_*` environment variable overrides (including secret tokens and keys).
    pub fn apply_env_overrides(&mut self) -> RkResult<()> {
        if let Ok(v) = std::env::var("RUSTKAFKA_MODE") {
            self.mode = match v.to_ascii_lowercase().as_str() {
                "standalone" => RunMode::Standalone,
                "ephemeral" => RunMode::Ephemeral,
                "cluster" => RunMode::Cluster,
                _ => return Err(RkError::Config(format!("invalid RUSTKAFKA_MODE: {v}"))),
            };
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_NODE_ID") {
            self.node_id = v
                .parse()
                .map_err(|_| RkError::Config(format!("invalid RUSTKAFKA_NODE_ID: {v}")))?;
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_LISTEN_ADDR") {
            self.listen_addr = v;
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_ADVERTISE_HOST") {
            self.advertise_host = v;
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_CLUSTER_ADDR") {
            self.cluster_addr = v;
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_HTTP_ADDR") {
            self.http_addr = v;
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_DATA_DIRS") {
            self.data_dirs = v
                .split(',')
                .map(|s| PathBuf::from(s.trim()))
                .filter(|p| !p.as_os_str().is_empty())
                .collect();
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_SEED_NODES") {
            self.seed_nodes = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_RACK") {
            self.rack = Some(v);
        }
        // Production secret env overrides so credentials need not be committed in TOML files
        if let Ok(v) = std::env::var("RUSTKAFKA_ADMIN_HTTP_TOKEN") {
            self.security.admin_http_token = Some(v);
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_CLUSTER_AUTH_TOKEN") {
            self.security.cluster_auth_token = Some(v);
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_OAUTH_SHARED_SECRET") {
            self.security.oauth_shared_secret = Some(v);
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_INTER_BROKER_PASSWORD") {
            self.security.inter_broker_password = Some(v);
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_S3_ACCESS_KEY") {
            self.tiered_storage.s3_access_key = Some(v);
        }
        if let Ok(v) = std::env::var("RUSTKAFKA_S3_SECRET_KEY") {
            self.tiered_storage.s3_secret_key = Some(v);
        }
        Ok(())
    }

    pub fn kafka_port(&self) -> RkResult<u16> {
        let addr: SocketAddr = self.listen_addr.parse().map_err(|e| {
            RkError::Config(format!("invalid listen_addr '{}': {e}", self.listen_addr))
        })?;
        Ok(addr.port())
    }

    pub fn retention_ms(&self) -> RkResult<i64> {
        parse_duration_ms(&self.defaults.retention)
    }

    pub fn retention_bytes(&self) -> RkResult<i64> {
        parse_byte_size(&self.defaults.retention_bytes)
    }

    pub fn segment_size_bytes(&self) -> RkResult<u64> {
        let v = parse_byte_size(&self.advanced.segment_size)?;
        if v <= 0 {
            return Err(RkError::Config("segment_size must be positive".into()));
        }
        Ok(v as u64)
    }

    pub fn max_message_bytes(&self) -> RkResult<usize> {
        let v = parse_byte_size(&self.advanced.max_message_size)?;
        if v <= 0 {
            return Err(RkError::Config("max_message_size must be positive".into()));
        }
        Ok(v as usize)
    }

    pub fn socket_request_max_bytes(&self) -> RkResult<usize> {
        let v = parse_byte_size(&self.advanced.socket_request_max_bytes)?;
        if v <= 0 {
            return Err(RkError::Config(
                "socket_request_max_bytes must be positive".into(),
            ));
        }
        Ok(v as usize)
    }

    pub fn effective_memory_budget_bytes(&self, hw: &HardwareProfile) -> RkResult<usize> {
        match &self.advanced.memory_budget {
            Some(s) => {
                let v = parse_byte_size(s)?;
                if v <= 0 {
                    return Err(RkError::Config("memory_budget must be positive".into()));
                }
                Ok(v as usize)
            }
            None => Ok(hw.recommended_memory_budget_bytes()),
        }
    }

    pub fn effective_hot_tail_cache_bytes(&self, hw: &HardwareProfile) -> RkResult<usize> {
        match &self.advanced.hot_tail_cache {
            Some(s) => {
                let v = parse_byte_size(s)?;
                if v < 0 {
                    return Err(RkError::Config("hot_tail_cache cannot be negative".into()));
                }
                Ok(v as usize)
            }
            None => Ok(hw.recommended_hot_tail_cache_bytes()),
        }
    }
}
