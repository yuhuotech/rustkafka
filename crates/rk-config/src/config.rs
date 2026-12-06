use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use rk_common::{NodeId, RkError, RkResult};
use serde::{Deserialize, Serialize};

use crate::hardware::HardwareProfile;
use crate::units::{parse_byte_size, parse_duration_ms};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunMode {
    Standalone,
    Ephemeral,
    Cluster,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FlushPolicy {
    ReplicatedAsync,
    Periodic,
    StrictSync,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum IoBackendKind {
    Auto,
    Posix,
    IoUring,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    None,
    Plain,
    Scram,
    Oauth,
    Gssapi,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefaultsConfig {
    #[serde(default = "default_partitions")]
    pub num_partitions: i32,
    #[serde(default = "default_replication_factor")]
    pub replication_factor: i16,
    #[serde(default = "default_min_insync_replicas")]
    pub min_insync_replicas: i16,
    #[serde(default = "default_retention")]
    pub retention: String,
    #[serde(default = "default_retention_bytes")]
    pub retention_bytes: String,
    #[serde(default = "default_auto_create_topics")]
    pub auto_create_topics: bool,
}

fn default_partitions() -> i32 {
    1
}
fn default_replication_factor() -> i16 {
    1
}
fn default_min_insync_replicas() -> i16 {
    1
}
fn default_retention() -> String {
    "7d".to_string()
}
fn default_retention_bytes() -> String {
    "unlimited".to_string()
}
fn default_auto_create_topics() -> bool {
    true
}

impl Default for DefaultsConfig {
    fn default() -> Self {
        Self {
            num_partitions: default_partitions(),
            replication_factor: default_replication_factor(),
            min_insync_replicas: default_min_insync_replicas(),
            retention: default_retention(),
            retention_bytes: default_retention_bytes(),
            auto_create_topics: default_auto_create_topics(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityConfig {
    #[serde(default)]
    pub tls: bool,
    #[serde(default)]
    pub cert_path: Option<PathBuf>,
    #[serde(default)]
    pub key_path: Option<PathBuf>,
    #[serde(default)]
    pub ca_cert_path: Option<PathBuf>,
    #[serde(default)]
    pub require_client_cert: bool,
    #[serde(default = "default_auth_mode")]
    pub auth: AuthMode,
    #[serde(default)]
    pub acl_enabled: bool,
    #[serde(default)]
    pub super_users: Vec<String>,
    #[serde(default)]
    pub static_users: HashMap<String, String>,
    #[serde(default)]
    pub oauth_shared_secret: Option<String>,
    #[serde(default)]
    pub oauth_jwks_endpoint_url: Option<String>,
    #[serde(default)]
    pub oauth_expected_issuer: Option<String>,
    #[serde(default)]
    pub oauth_expected_audience: Option<String>,
    #[serde(default = "default_oauth_jwks_refresh_secs")]
    pub oauth_jwks_refresh_secs: u64,
    #[serde(default)]
    pub kerberos_keytab_path: Option<PathBuf>,
    #[serde(default = "default_kerberos_service_name")]
    pub kerberos_service_name: String,
    #[serde(default = "default_kerberos_clock_skew_secs")]
    pub kerberos_allowed_clock_skew_secs: i64,
    #[serde(default)]
    pub admin_http_token: Option<String>,
    #[serde(default)]
    pub inter_broker_username: Option<String>,
    #[serde(default)]
    pub inter_broker_password: Option<String>,
    #[serde(default)]
    pub inter_broker_tls_server_name: Option<String>,
    #[serde(default)]
    pub cluster_tls: bool,
    #[serde(default)]
    pub cluster_auth_token: Option<String>,
}

fn default_auth_mode() -> AuthMode {
    AuthMode::None
}

fn default_oauth_jwks_refresh_secs() -> u64 {
    300
}

fn default_kerberos_service_name() -> String {
    "kafka".to_string()
}

fn default_kerberos_clock_skew_secs() -> i64 {
    300
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            tls: false,
            cert_path: None,
            key_path: None,
            ca_cert_path: None,
            require_client_cert: false,
            auth: AuthMode::None,
            acl_enabled: false,
            super_users: vec!["User:admin".to_string()],
            static_users: HashMap::new(),
            oauth_shared_secret: None,
            oauth_jwks_endpoint_url: None,
            oauth_expected_issuer: None,
            oauth_expected_audience: None,
            oauth_jwks_refresh_secs: default_oauth_jwks_refresh_secs(),
            kerberos_keytab_path: None,
            kerberos_service_name: default_kerberos_service_name(),
            kerberos_allowed_clock_skew_secs: default_kerberos_clock_skew_secs(),
            admin_http_token: None,
            inter_broker_username: None,
            inter_broker_password: None,
            inter_broker_tls_server_name: None,
            cluster_tls: false,
            cluster_auth_token: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdvancedConfig {
    #[serde(default)]
    pub memory_budget: Option<String>,
    #[serde(default)]
    pub hot_tail_cache: Option<String>,
    #[serde(default = "default_segment_size")]
    pub segment_size: String,
    #[serde(default = "default_max_message_size")]
    pub max_message_size: String,
    #[serde(default = "default_socket_request_max_bytes")]
    pub socket_request_max_bytes: String,
    #[serde(default = "default_connections_max_idle_ms")]
    pub connections_max_idle_ms: u64,
    #[serde(default = "default_flush_policy")]
    pub flush_policy: FlushPolicy,
    #[serde(default = "default_flush_interval_ms")]
    pub flush_interval_ms: u64,
    #[serde(default = "default_io_backend")]
    pub io_backend: IoBackendKind,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    #[serde(default = "default_max_open_fds")]
    pub max_open_fds: usize,
    #[serde(default = "default_offsets_topic_partitions")]
    pub offsets_topic_partitions: i32,
    #[serde(default = "default_txn_topic_partitions")]
    pub transaction_topic_partitions: i32,
    #[serde(default = "default_group_min_session_timeout_ms")]
    pub group_min_session_timeout_ms: i32,
    #[serde(default = "default_group_max_session_timeout_ms")]
    pub group_max_session_timeout_ms: i32,
    #[serde(default = "default_replica_lag_time_max_ms")]
    pub replica_lag_time_max_ms: i64,
    #[serde(default = "default_enable_web_ui")]
    pub enable_web_ui: bool,
}

fn default_segment_size() -> String {
    "1GB".to_string()
}
fn default_max_message_size() -> String {
    "16MB".to_string()
}
fn default_socket_request_max_bytes() -> String {
    "100MB".to_string()
}
fn default_connections_max_idle_ms() -> u64 {
    540_000
}
fn default_flush_policy() -> FlushPolicy {
    FlushPolicy::Periodic
}
fn default_flush_interval_ms() -> u64 {
    100
}
fn default_io_backend() -> IoBackendKind {
    IoBackendKind::Auto
}
fn default_max_connections() -> usize {
    4096
}
fn default_max_open_fds() -> usize {
    4096
}
fn default_offsets_topic_partitions() -> i32 {
    50
}
fn default_txn_topic_partitions() -> i32 {
    50
}
fn default_group_min_session_timeout_ms() -> i32 {
    6_000
}
fn default_group_max_session_timeout_ms() -> i32 {
    1_800_000
}
fn default_replica_lag_time_max_ms() -> i64 {
    30_000
}
fn default_enable_web_ui() -> bool {
    true
}

impl Default for AdvancedConfig {
    fn default() -> Self {
        Self {
            memory_budget: None,
            hot_tail_cache: None,
            segment_size: default_segment_size(),
            max_message_size: default_max_message_size(),
            socket_request_max_bytes: default_socket_request_max_bytes(),
            connections_max_idle_ms: default_connections_max_idle_ms(),
            flush_policy: default_flush_policy(),
            flush_interval_ms: default_flush_interval_ms(),
            io_backend: default_io_backend(),
            max_connections: default_max_connections(),
            max_open_fds: default_max_open_fds(),
            offsets_topic_partitions: default_offsets_topic_partitions(),
            transaction_topic_partitions: default_txn_topic_partitions(),
            group_min_session_timeout_ms: default_group_min_session_timeout_ms(),
            group_max_session_timeout_ms: default_group_max_session_timeout_ms(),
            replica_lag_time_max_ms: default_replica_lag_time_max_ms(),
            enable_web_ui: default_enable_web_ui(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TieredBackendKind {
    LocalDir,
    S3,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TieredStorageConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_tiered_backend")]
    pub backend: TieredBackendKind,
    #[serde(default)]
    pub local_dir: Option<PathBuf>,
    #[serde(default)]
    pub s3_endpoint: Option<String>,
    #[serde(default = "default_s3_bucket")]
    pub s3_bucket: String,
    #[serde(default = "default_s3_region")]
    pub s3_region: String,
    #[serde(default = "default_s3_prefix")]
    pub s3_prefix: String,
    #[serde(default)]
    pub s3_access_key: Option<String>,
    #[serde(default)]
    pub s3_secret_key: Option<String>,
    #[serde(default = "default_tiered_offload_interval_ms")]
    pub offload_interval_ms: u64,
}

fn default_tiered_backend() -> TieredBackendKind {
    TieredBackendKind::LocalDir
}
fn default_s3_bucket() -> String {
    "rustkafka-tiered".to_string()
}
fn default_s3_region() -> String {
    "us-east-1".to_string()
}
fn default_s3_prefix() -> String {
    "segments".to_string()
}
fn default_tiered_offload_interval_ms() -> u64 {
    5_000
}

impl Default for TieredStorageConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            backend: default_tiered_backend(),
            local_dir: None,
            s3_endpoint: None,
            s3_bucket: default_s3_bucket(),
            s3_region: default_s3_region(),
            s3_prefix: default_s3_prefix(),
            s3_access_key: None,
            s3_secret_key: None,
            offload_interval_ms: default_tiered_offload_interval_ms(),
        }
    }
}

/// Foolproof top-level RustKafka configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    #[serde(default = "default_mode")]
    pub mode: RunMode,
    #[serde(default = "default_node_id")]
    pub node_id: NodeId,
    #[serde(default = "default_cluster_id")]
    pub cluster_id: Option<String>,
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
    #[serde(default = "default_advertise_host")]
    pub advertise_host: String,
    #[serde(default = "default_cluster_addr")]
    pub cluster_addr: String,
    #[serde(default = "default_http_addr")]
    pub http_addr: String,
    #[serde(default = "default_data_dirs")]
    pub data_dirs: Vec<PathBuf>,
    #[serde(default)]
    pub rack: Option<String>,
    #[serde(default)]
    pub seed_nodes: Vec<String>,
    #[serde(default)]
    pub defaults: DefaultsConfig,
    #[serde(default)]
    pub security: SecurityConfig,
    #[serde(default)]
    pub tiered_storage: TieredStorageConfig,
    #[serde(default)]
    pub advanced: AdvancedConfig,
}

fn default_mode() -> RunMode {
    RunMode::Standalone
}
fn default_node_id() -> NodeId {
    1
}
fn default_cluster_id() -> Option<String> {
    None
}
fn default_listen_addr() -> String {
    "0.0.0.0:9092".to_string()
}
fn default_advertise_host() -> String {
    "127.0.0.1".to_string()
}
fn default_cluster_addr() -> String {
    "0.0.0.0:9093".to_string()
}
fn default_http_addr() -> String {
    "127.0.0.1:18080".to_string()
}
fn default_data_dirs() -> Vec<PathBuf> {
    vec![PathBuf::from("./data")]
}

impl Default for Config {
    fn default() -> Self {
        Self::standalone()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum CheckStatus {
    Ok,
    Warn,
    Fail,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DoctorCheck {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
    pub recommendation: Option<String>,
}

impl Config {
    pub fn standalone() -> Self {
        Self {
            mode: RunMode::Standalone,
            node_id: default_node_id(),
            cluster_id: None,
            listen_addr: default_listen_addr(),
            advertise_host: default_advertise_host(),
            cluster_addr: default_cluster_addr(),
            http_addr: default_http_addr(),
            data_dirs: default_data_dirs(),
            rack: None,
            seed_nodes: Vec::new(),
            defaults: DefaultsConfig::default(),
            security: SecurityConfig::default(),
            tiered_storage: TieredStorageConfig::default(),
            advanced: AdvancedConfig::default(),
        }
    }

    pub fn ephemeral() -> Self {
        let mut cfg = Self::standalone();
        cfg.mode = RunMode::Ephemeral;
        cfg.listen_addr = "127.0.0.1:0".to_string();
        cfg.cluster_addr = "127.0.0.1:0".to_string();
        cfg.http_addr = "127.0.0.1:0".to_string();
        cfg.advanced.flush_policy = FlushPolicy::ReplicatedAsync;
        cfg
    }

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

    pub fn from_file(path: &Path) -> RkResult<Self> {
        let content = std::fs::read_to_string(path).map_err(|e| {
            RkError::Config(format!(
                "failed to read config file {}: {e}",
                path.display()
            ))
        })?;
        Self::from_toml_str(&content)
    }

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
        let http_sa: SocketAddr = self.http_addr.parse().map_err(|e| {
            RkError::Config(format!("invalid http_addr '{}': {e}", self.http_addr))
        })?;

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

        if self.advertise_host.trim().is_empty() || self.advertise_host == "0.0.0.0" {
            return Err(RkError::Config(
                "advertise_host cannot be empty or '0.0.0.0'; set a routable IP or hostname"
                    .into(),
            ));
        }
        if self.data_dirs.is_empty() {
            return Err(RkError::Config(
                "data_dirs must contain at least one directory".into(),
            ));
        }
        let mut unique_dirs = std::collections::BTreeSet::new();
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
            return Err(RkError::Config("defaults.num_partitions must be > 0".into()));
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
        // Reject empty or whitespace-only secret tokens
        for (field, val) in [
            ("security.admin_http_token", self.security.admin_http_token.as_deref()),
            ("security.cluster_auth_token", self.security.cluster_auth_token.as_deref()),
            ("security.oauth_shared_secret", self.security.oauth_shared_secret.as_deref()),
            ("security.inter_broker_password", self.security.inter_broker_password.as_deref()),
        ] {
            if let Some(s) = val
                && s.trim().is_empty()
            {
                return Err(RkError::Config(format!("{field} must not be empty or whitespace")));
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
        if self.security.auth == AuthMode::Gssapi && self.security.kerberos_keytab_path.is_none() {
            return Err(RkError::Config(
                "security.auth=gssapi requires security.kerberos_keytab_path".into(),
            ));
        }

        if self.advanced.flush_interval_ms == 0 {
            return Err(RkError::Config("advanced.flush_interval_ms must be > 0".into()));
        }
        if self.advanced.max_connections == 0 {
            return Err(RkError::Config("advanced.max_connections must be > 0".into()));
        }
        if self.advanced.max_open_fds == 0 {
            return Err(RkError::Config("advanced.max_open_fds must be > 0".into()));
        }
        if self.advanced.group_min_session_timeout_ms <= 0
            || self.advanced.group_min_session_timeout_ms > self.advanced.group_max_session_timeout_ms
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
        if self.tiered_storage.enabled && self.tiered_storage.backend == TieredBackendKind::S3 {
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
                    "tiered_storage.backend=s3 requires non-empty tiered_storage.s3_bucket".into(),
                ));
            }
        }

        // Validate human-readable unit fields eagerly
        let _ = self.retention_ms()?;
        let _ = self.retention_bytes()?;
        let _ = self.segment_size_bytes()?;
        let _ = self.max_message_bytes()?;
        let _ = self.socket_request_max_bytes()?;
        let hw = HardwareProfile::detect();
        let _ = self.effective_memory_budget_bytes(&hw)?;
        let _ = self.effective_hot_tail_cache_bytes(&hw)?;

        Ok(())
    }

    /// Runs built-in environment & configuration pre-flight diagnostics (`rustkafka doctor`).
    pub fn doctor_checks(&self) -> Vec<DoctorCheck> {
        let hw = HardwareProfile::detect();
        let mut checks = Vec::new();

        match self.validate() {
            Ok(()) => checks.push(DoctorCheck {
                name: "config.validation".into(),
                status: CheckStatus::Ok,
                detail: format!("mode={:?}, node_id={}, listen={}", self.mode, self.node_id, self.listen_addr),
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
                recommendation: Some("Enable security.tls=true to protect credentials in transit".into()),
            });
        } else {
            checks.push(DoctorCheck {
                name: "security.transport".into(),
                status: CheckStatus::Ok,
                detail: format!("tls={}, auth={:?}, acl={}", self.security.tls, self.security.auth, self.security.acl_enabled),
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
                detail: format!("http_addr={} is non-loopback without admin_http_token", self.http_addr),
                recommendation: Some(
                    "Bind http_addr to 127.0.0.1:18080 or configure security.admin_http_token".into(),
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
            detail: format!("configured={:?}, runtime={io_status}", self.advanced.io_backend),
            recommendation: None,
        });

        // Check TLS/Kerberos file readability when configured
        for (label, opt_path) in [
            ("security.cert_path", self.security.cert_path.as_deref()),
            ("security.key_path", self.security.key_path.as_deref()),
            ("security.ca_cert_path", self.security.ca_cert_path.as_deref()),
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
                    recommendation: Some("Ensure directories exist and are writable by the broker user".into()),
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
                                Some("Raise open FD limit (ulimit -n 65536 / LimitNOFILE=65536)".into()),
                            )
                        } else if soft < 8192 {
                            (
                                CheckStatus::Warn,
                                Some("Recommended open FD limit is >= 65536 for production brokers".into()),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standalone_and_ephemeral_defaults_validate() {
        let s = Config::standalone();
        s.validate().unwrap();
        assert_eq!(s.kafka_port().unwrap(), 9092);
        assert_eq!(s.retention_ms().unwrap(), 7 * 86_400_000);
        assert_eq!(s.retention_bytes().unwrap(), -1);
        assert_eq!(s.segment_size_bytes().unwrap(), 1024 * 1024 * 1024);
        assert_eq!(s.max_message_bytes().unwrap(), 16 * 1024 * 1024);

        let e = Config::ephemeral();
        e.validate().unwrap();
        assert_eq!(e.mode, RunMode::Ephemeral);
        assert_eq!(e.kafka_port().unwrap(), 0);
    }

    #[test]
    fn toml_parsing_and_cluster_auto_flush_policy() {
        let toml = r#"
mode = "cluster"
node_id = 2
advertise_host = "10.0.0.2"
rack = "az-b"
seed_nodes = ["10.0.0.1:9093", "10.0.0.2:9093", "10.0.0.3:9093"]

[defaults]
num_partitions = 6
replication_factor = 3
min_insync_replicas = 2
retention = "3d"
retention_bytes = "50GB"

[advanced]
memory_budget = "512MB"
hot_tail_cache = "128MB"
"#;
        let cfg = Config::from_toml_str(toml).unwrap();
        assert_eq!(cfg.mode, RunMode::Cluster);
        assert_eq!(cfg.node_id, 2);
        assert_eq!(cfg.rack.as_deref(), Some("az-b"));
        assert_eq!(cfg.advanced.flush_policy, FlushPolicy::ReplicatedAsync);
        let hw = HardwareProfile::detect();
        assert_eq!(cfg.effective_memory_budget_bytes(&hw).unwrap(), 512 * 1024 * 1024);
        assert_eq!(cfg.effective_hot_tail_cache_bytes(&hw).unwrap(), 128 * 1024 * 1024);

        let checks = cfg.doctor_checks();
        assert!(checks.iter().all(|c| c.status == CheckStatus::Ok));

        // Explicit flush_policy = "periodic" in Cluster mode must be preserved!
        let explicit_toml = r#"
mode = "cluster"
node_id = 3
advertise_host = "10.0.0.3"
[advanced]
flush_policy = "periodic"
"#;
        let cfg2 = Config::from_toml_str(explicit_toml).unwrap();
        assert_eq!(cfg2.advanced.flush_policy, FlushPolicy::Periodic);
    }

    #[test]
    fn rejects_invalid_configs_and_warns_in_doctor() {
        let mut cfg = Config::standalone();
        cfg.advertise_host = "0.0.0.0".into();
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.defaults.min_insync_replicas = 3;
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.security.tls = true;
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.security.require_client_cert = true;
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.mode = RunMode::Cluster;
        cfg.security.auth = AuthMode::Plain;
        let checks = cfg.doctor_checks();
        assert!(checks.iter().any(|c| c.name == "network.advertise_host" && c.status == CheckStatus::Warn));
        assert!(checks.iter().any(|c| c.name == "security.transport" && c.status == CheckStatus::Warn));
    }

    #[test]
    fn loads_config_from_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rustkafka.toml");
        std::fs::write(&path, "node_id = 7\nadvertise_host = \"127.0.0.1\"\n").unwrap();
        let cfg = Config::from_file(&path).unwrap();
        assert_eq!(cfg.node_id, 7);
        assert!(Config::from_file(&dir.path().join("missing.toml")).is_err());
    }
}
