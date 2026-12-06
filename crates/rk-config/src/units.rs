//! Human-readable duration and byte-size configuration parsers.

use rk_common::{RkError, RkResult};

fn parse_non_negative_scaled(num_part: &str, mult: i64, kind: &str, raw: &str) -> RkResult<i64> {
    let n: i64 = num_part
        .trim()
        .parse()
        .map_err(|_| RkError::Config(format!("invalid {kind}: {raw}")))?;
    if n < 0 {
        return Err(RkError::Config(format!(
            "negative {kind} not allowed: {raw}"
        )));
    }
    n.checked_mul(mult)
        .ok_or_else(|| RkError::Config(format!("{kind} overflow: {raw}")))
}

/// Parses human-readable duration strings such as `"7d"`, `"12h"`, `"30m"`, `"10s"`, `"500ms"`,
/// or `"-1"` / `"unlimited"` / `"infinite"`.
pub fn parse_duration_ms(input: &str) -> RkResult<i64> {
    let s = input.trim().to_ascii_lowercase();
    if s.is_empty() {
        return Err(RkError::Config("empty duration string".into()));
    }
    if s == "unlimited" || s == "-1" || s == "infinite" {
        return Ok(-1);
    }

    let suffixes: &[(&str, i64)] = &[
        ("ms", 1),
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("m", 60_000),
        ("s", 1_000),
    ];
    for &(suffix, mult) in suffixes {
        if let Some(num_part) = s.strip_suffix(suffix) {
            return parse_non_negative_scaled(num_part, mult, "duration", input);
        }
    }
    parse_non_negative_scaled(&s, 1, "duration", input)
}

/// Parses human-readable byte sizes such as `"512MB"`, `"100GB"`, `"64KiB"`, `"4096"`,
/// or `"unlimited"` / `"-1"`.
///
/// Both IEC (`KiB`/`MiB`/`GiB`/`TiB`) and SI-style (`KB`/`MB`/`GB`/`TB`) suffixes map to binary
/// powers of 1024 to match common Kafka/JVM configuration conventions.
pub fn parse_byte_size(input: &str) -> RkResult<i64> {
    let s = input.trim().to_ascii_uppercase();
    if s.is_empty() {
        return Err(RkError::Config("empty byte size string".into()));
    }
    if s == "UNLIMITED" || s == "-1" {
        return Ok(-1);
    }

    let suffixes: &[(&str, i64)] = &[
        ("TIB", 1024_i64.pow(4)),
        ("TB", 1024_i64.pow(4)),
        ("GIB", 1024_i64.pow(3)),
        ("GB", 1024_i64.pow(3)),
        ("MIB", 1024_i64.pow(2)),
        ("MB", 1024_i64.pow(2)),
        ("KIB", 1024),
        ("KB", 1024),
        ("B", 1),
    ];
    for &(suffix, mult) in suffixes {
        if let Some(num_part) = s.strip_suffix(suffix) {
            return parse_non_negative_scaled(num_part, mult, "byte size", input);
        }
    }
    parse_non_negative_scaled(&s, 1, "byte size", input)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_durations() {
        assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
        assert_eq!(parse_duration_ms("10s").unwrap(), 10_000);
        assert_eq!(parse_duration_ms("5m").unwrap(), 300_000);
        assert_eq!(parse_duration_ms("2h").unwrap(), 7_200_000);
        assert_eq!(parse_duration_ms("7d").unwrap(), 604_800_000);
        assert_eq!(parse_duration_ms("1234").unwrap(), 1234);
        assert_eq!(parse_duration_ms("unlimited").unwrap(), -1);
        assert_eq!(parse_duration_ms("infinite").unwrap(), -1);
        assert_eq!(parse_duration_ms("-1").unwrap(), -1);
        assert!(parse_duration_ms("").is_err());
        assert!(parse_duration_ms("-5s").is_err());
        assert!(parse_duration_ms("-500ms").is_err());
        assert!(parse_duration_ms("abc").is_err());
        assert!(parse_duration_ms("999999999999999d").is_err());
    }

    #[test]
    fn parse_sizes() {
        assert_eq!(parse_byte_size("512B").unwrap(), 512);
        assert_eq!(parse_byte_size("64KB").unwrap(), 65_536);
        assert_eq!(parse_byte_size("64KiB").unwrap(), 65_536);
        assert_eq!(parse_byte_size("10MB").unwrap(), 10 * 1024 * 1024);
        assert_eq!(parse_byte_size("2GB").unwrap(), 2 * 1024 * 1024 * 1024);
        assert_eq!(parse_byte_size("1TB").unwrap(), 1024_i64.pow(4));
        assert_eq!(parse_byte_size("4096").unwrap(), 4096);
        assert_eq!(parse_byte_size("unlimited").unwrap(), -1);
        assert!(parse_byte_size("").is_err());
        assert!(parse_byte_size("-10MB").is_err());
        assert!(parse_byte_size("xyz").is_err());
        assert!(parse_byte_size("99999999TB").is_err());
    }
}
