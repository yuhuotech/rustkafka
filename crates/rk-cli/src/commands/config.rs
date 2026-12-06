use std::path::Path;

use rk_common::{RkError, RkResult};
use rk_config::{CheckStatus, HardwareProfile};

use super::load_config_with_env;

pub(crate) fn run_config(config_path: Option<&Path>) -> RkResult<String> {
    let cfg = load_config_with_env(config_path)?.redacted();
    toml::to_string_pretty(&cfg).map_err(|e| RkError::Config(format!("serialize config: {e}")))
}

pub(crate) fn run_doctor(config_path: Option<&Path>) -> RkResult<String> {
    let cfg = load_config_with_env(config_path)?;
    let hw = HardwareProfile::detect();
    let checks = cfg.doctor_checks();
    let mut out = format!(
        "RustKafka Doctor (os={}, cores={}, auto_budget={}MB)\n",
        hw.os,
        hw.cpu_cores,
        hw.recommended_memory_budget_bytes() / (1024 * 1024)
    );
    let mut fail_count = 0usize;
    for c in checks {
        let tag = match c.status {
            CheckStatus::Ok => "[OK]  ",
            CheckStatus::Warn => "[WARN]",
            CheckStatus::Fail => {
                fail_count += 1;
                "[FAIL]"
            }
        };
        out.push_str(&format!("{tag} {}: {}\n", c.name, c.detail));
        if let Some(rec) = c.recommendation {
            out.push_str(&format!("       -> {rec}\n"));
        }
    }
    if fail_count > 0 {
        return Err(RkError::Config(format!(
            "{out}doctor found {fail_count} failing pre-flight check(s)"
        )));
    }
    Ok(out)
}
