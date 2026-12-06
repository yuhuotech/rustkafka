//! Configuration schema definitions, enums, and serde defaults for RustKafka.

use std::collections::HashMap;
use std::path::PathBuf;

use rk_common::NodeId;
use serde::{Deserialize, Serialize};

/// Broker execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunMode {
    Standalone,
    Ephemeral,
    Cluster,
}

/// Durability policy controlling how segment writes are flushed to disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FlushPolicy {
    ReplicatedAsync,
    Periodic,
    StrictSync,
}

/// Storage I/O backend selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum IoBackendKind {
    Auto,
    Posix,
    IoUring,
}

/// Client SASL authentication mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    None,
    Plain,
    Scram,
    Oauth,
    Gssapi,
}

/// Default topic and replication settings.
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

/// TLS/mTLS, SASL, OIDC, Kerberos, ACL, and inter-broker security configuration.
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
    #[serde(default = "default_super_users")]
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

fn default_super_users() -> Vec<String> {
    vec!["User:admin".to_string()]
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
            super_users: default_super_users(),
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

/// Advanced runtime, storage, and networking tuning knobs.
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

/// KIP-405 remote tiered storage backend kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TieredBackendKind {
    LocalDir,
    S3,
}

/// KIP-405 tiered storage configuration.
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
    #[serde(default)]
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

pub(super) fn default_mode() -> RunMode {
    RunMode::Standalone
}
pub(super) fn default_node_id() -> NodeId {
    1
}
pub(super) fn default_listen_addr() -> String {
    "0.0.0.0:9092".to_string()
}
pub(super) fn default_advertise_host() -> String {
    "127.0.0.1".to_string()
}
pub(super) fn default_cluster_addr() -> String {
    "0.0.0.0:9093".to_string()
}
pub(super) fn default_http_addr() -> String {
    "127.0.0.1:18080".to_string()
}
pub(super) fn default_data_dirs() -> Vec<PathBuf> {
    vec![PathBuf::from("./data")]
}

impl Default for Config {
    fn default() -> Self {
        Self::standalone()
    }
}
