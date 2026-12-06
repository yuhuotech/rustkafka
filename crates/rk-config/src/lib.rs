//! Zero-config defaults, hardware-adaptive auto-tuning, TOML/ENV loading, secret redaction,
//! validation, and `rustkafka doctor` host diagnostics.

pub mod config;
pub mod hardware;
pub mod units;

pub use config::{
    AdvancedConfig, AuthMode, CheckStatus, Config, DefaultsConfig, DoctorCheck, FlushPolicy,
    IoBackendKind, RunMode, SecurityConfig, TieredBackendKind, TieredStorageConfig,
    redact_url_userinfo,
};
pub use hardware::HardwareProfile;
pub use units::{parse_byte_size, parse_duration_ms};
