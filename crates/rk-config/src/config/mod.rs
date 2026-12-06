//! Top-level configuration constructors and cohesive submodule re-exports.

mod doctor;
mod loader;
mod redact;
mod schema;
mod validate;

pub use doctor::{CheckStatus, DoctorCheck};
pub use redact::redact_url_userinfo;
pub use schema::{
    AdvancedConfig, AuthMode, Config, DefaultsConfig, FlushPolicy, IoBackendKind, RunMode,
    SecurityConfig, TieredBackendKind, TieredStorageConfig,
};

impl Config {
    /// Returns a ready-to-run standalone configuration with zero required user setup.
    pub fn standalone() -> Self {
        Self {
            mode: schema::default_mode(),
            node_id: schema::default_node_id(),
            cluster_id: None,
            listen_addr: schema::default_listen_addr(),
            advertise_host: schema::default_advertise_host(),
            cluster_addr: schema::default_cluster_addr(),
            http_addr: schema::default_http_addr(),
            data_dirs: schema::default_data_dirs(),
            rack: None,
            seed_nodes: Vec::new(),
            defaults: DefaultsConfig::default(),
            security: SecurityConfig::default(),
            tiered_storage: TieredStorageConfig::default(),
            advanced: AdvancedConfig::default(),
        }
    }

    /// Returns an ephemeral configuration binding port `0` for fast local/CI testing.
    pub fn ephemeral() -> Self {
        let mut cfg = Self::standalone();
        cfg.mode = RunMode::Ephemeral;
        cfg.listen_addr = "127.0.0.1:0".to_string();
        cfg.cluster_addr = "127.0.0.1:0".to_string();
        cfg.http_addr = "127.0.0.1:0".to_string();
        cfg.advanced.flush_policy = FlushPolicy::ReplicatedAsync;
        cfg
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::hardware::HardwareProfile;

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
        assert_eq!(
            cfg.effective_memory_budget_bytes(&hw).unwrap(),
            512 * 1024 * 1024
        );
        assert_eq!(
            cfg.effective_hot_tail_cache_bytes(&hw).unwrap(),
            128 * 1024 * 1024
        );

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
    fn partial_security_toml_preserves_default_super_users_unless_explicit() {
        let partial = Config::from_toml_str("[security]\ntls = false\n").unwrap();
        assert_eq!(partial.security.super_users, vec!["User:admin".to_string()]);

        let explicit_empty = Config::from_toml_str("[security]\nsuper_users = []\n").unwrap();
        assert!(explicit_empty.security.super_users.is_empty());
    }

    #[test]
    fn redacted_masks_all_secrets_and_embedded_url_userinfo() {
        let mut cfg = Config::standalone();
        cfg.security
            .static_users
            .insert("alice".into(), "s3cr3t".into());
        cfg.security.oauth_shared_secret = Some("hmac-key".into());
        cfg.security.oauth_jwks_endpoint_url =
            Some("https://oidc-user:topsecret@idp.example.com/jwks.json".into());
        cfg.security.admin_http_token = Some("adm-tok".into());
        cfg.security.inter_broker_password = Some("ib-pass".into());
        cfg.security.cluster_auth_token = Some("raft-tok".into());
        cfg.tiered_storage.s3_access_key = Some("AKIA123".into());
        cfg.tiered_storage.s3_secret_key = Some("SECRET456".into());
        cfg.tiered_storage.s3_endpoint = Some("https://minio:pass@s3.internal:9000/bucket".into());

        let redacted = cfg.redacted();
        assert_eq!(redacted.security.static_users["alice"], "***");
        assert_eq!(
            redacted.security.oauth_shared_secret.as_deref(),
            Some("***")
        );
        assert_eq!(
            redacted.security.oauth_jwks_endpoint_url.as_deref(),
            Some("https://***@idp.example.com/jwks.json")
        );
        assert_eq!(redacted.security.admin_http_token.as_deref(), Some("***"));
        assert_eq!(
            redacted.security.inter_broker_password.as_deref(),
            Some("***")
        );
        assert_eq!(redacted.security.cluster_auth_token.as_deref(), Some("***"));
        assert_eq!(
            redacted.tiered_storage.s3_access_key.as_deref(),
            Some("***")
        );
        assert_eq!(
            redacted.tiered_storage.s3_secret_key.as_deref(),
            Some("***")
        );
        assert_eq!(
            redacted.tiered_storage.s3_endpoint.as_deref(),
            Some("https://***@s3.internal:9000/bucket")
        );
        // Plain URL without userinfo remains unchanged
        assert_eq!(
            redact_url_userinfo("https://idp.example.com/jwks.json"),
            "https://idp.example.com/jwks.json"
        );
    }

    #[test]
    fn rejects_invalid_configs_and_warns_in_doctor() {
        let mut cfg = Config::standalone();
        cfg.advertise_host = "0.0.0.0".into();
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.advertise_host = "::".into();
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

        // Port conflict & duplicate data_dirs & whitespace token & zero internal partitions
        let mut cfg = Config::standalone();
        cfg.cluster_addr = "0.0.0.0:9092".into();
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.data_dirs = vec![PathBuf::from("./d1"), PathBuf::from("./d1")];
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.security.admin_http_token = Some("   ".into());
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.advanced.offsets_topic_partitions = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = Config::standalone();
        cfg.mode = RunMode::Cluster;
        cfg.security.auth = AuthMode::Plain;
        cfg.security.cert_path = Some(PathBuf::from("/nonexistent/cert.pem"));
        let checks = cfg.doctor_checks();
        assert!(
            checks
                .iter()
                .any(|c| c.name == "network.advertise_host" && c.status == CheckStatus::Warn)
        );
        assert!(
            checks
                .iter()
                .any(|c| c.name == "security.transport" && c.status == CheckStatus::Warn)
        );
        assert!(
            checks
                .iter()
                .any(|c| c.name == "security.cert_path" && c.status == CheckStatus::Fail)
        );

        let mut exposed_http = Config::standalone();
        exposed_http.http_addr = "0.0.0.0:18080".into();
        let http_checks = exposed_http.doctor_checks();
        assert!(
            http_checks
                .iter()
                .any(|c| c.name == "security.admin_http" && c.status == CheckStatus::Warn)
        );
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
